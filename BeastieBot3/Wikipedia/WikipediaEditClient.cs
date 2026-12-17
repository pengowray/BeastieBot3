using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using BeastieBot3.Configuration;

// Action API client that can log in and save pages, for WikipediaPostDraftsCommand (whole pages in
// user space, EditAsync) and WikipediaUpdateTaxoboxStatusCommand (articles other people edit,
// ReadForEditAsync and EditExistingAsync). Separate from
// WikipediaApiClient, which only reads and has no session.
//
// Login uses a bot password (Special:BotPasswords): the username is "Account@BotName" and the
// password is the one MediaWiki generated for it, never the account's own password. The session
// lives in this client's cookie container and ends when the process exits.
//
// Every save carries assert=user (fails instead of editing logged out), maxlag=5 (waits when the
// database replicas lag) and watchlist=nochange (posting 150 drafts does not fill the watchlist).

namespace BeastieBot3.Wikipedia;

internal sealed record PageRevisionInfo(string Title, bool Exists, string? Sha1, long Size);

internal enum EditStatus {
    Created,
    Updated,
    Unchanged,
    Failed,
}

/// <summary>Code: MediaWiki's error code for a failed save ("editconflict", "protectedpage"). RevisionId: the new revision.</summary>
internal sealed record EditOutcome(EditStatus Status, string? Message = null, string? Code = null, long? RevisionId = null);

/// <summary>An article as it is now, with what a save needs to refuse to overwrite a later edit.</summary>
internal sealed record LivePage(string Title, long RevisionId, string RevisionTimestamp, string ReadAt, string Text, bool IsRedirect);

/// <summary>The account's state, read together with a page. HasMessages: its talk page has a message it has not read.</summary>
internal sealed record AccountState(bool HasMessages, bool Blocked);

/// <summary>A page below a base title, and whether it is a redirect.</summary>
internal sealed record SubpageInfo(string Title, bool IsRedirect);

internal sealed class WikipediaEditClient : ITaxoboxArticles, IDisposable {
    private const int MaxTitlesPerQuery = 50;
    private const int MaxLagSeconds = 5;
    private static readonly TimeSpan ReadTimeout = TimeSpan.FromSeconds(60);
    // A 2 MB list with thousands of templates can take minutes to parse on save.
    private static readonly TimeSpan EditTimeout = TimeSpan.FromMinutes(5);

    private readonly HttpClient _http;
    private readonly Uri _endpoint;
    private string? _csrfToken;

    public WikipediaEditClient(WikipediaConfiguration configuration) : this(configuration, new SocketsHttpHandler {
        AutomaticDecompression = DecompressionMethods.All,
        CookieContainer = new CookieContainer(),
        UseCookies = true,
    }) {
    }

    // For tests: a handler that answers without a network.
    internal WikipediaEditClient(WikipediaConfiguration configuration, HttpMessageHandler handler) {
        _endpoint = configuration.ActionEndpoint;
        _http = new HttpClient(handler) { Timeout = Timeout.InfiniteTimeSpan };
        _http.DefaultRequestHeaders.UserAgent.ParseAdd(configuration.UserAgent);
        _http.DefaultRequestHeaders.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
    }

    public string? LoggedInAs { get; private set; }

    // Returns null on success, or the reason MediaWiki gave for refusing the login.
    public async Task<string?> LoginAsync(string username, string password, CancellationToken ct) {
        using var tokenDoc = await GetAsync("action=query&meta=tokens&type=login", ct).ConfigureAwait(false);
        var loginToken = tokenDoc.RootElement.GetProperty("query").GetProperty("tokens").GetProperty("logintoken").GetString();

        using var loginDoc = await PostFormAsync(new Dictionary<string, string> {
            ["action"] = "login",
            ["lgname"] = username,
            ["lgpassword"] = password,
            ["lgtoken"] = loginToken ?? string.Empty,
        }, ReadTimeout, ct).ConfigureAwait(false);
        var login = loginDoc.RootElement.GetProperty("login");
        if (login.GetProperty("result").GetString() != "Success") {
            return login.TryGetProperty("reason", out var reason) ? reason.GetString() : login.GetProperty("result").GetString();
        }
        LoggedInAs = login.GetProperty("lgusername").GetString();

        using var csrfDoc = await GetAsync("action=query&meta=tokens&type=csrf", ct).ConfigureAwait(false);
        _csrfToken = csrfDoc.RootElement.GetProperty("query").GetProperty("tokens").GetProperty("csrftoken").GetString();
        return null;
    }

    // Latest revision of each title, keyed by the title as given. Works without logging in.
    public async Task<IReadOnlyDictionary<string, PageRevisionInfo>> GetLatestRevisionsAsync(IReadOnlyList<string> titles, CancellationToken ct) {
        var result = new Dictionary<string, PageRevisionInfo>(StringComparer.Ordinal);
        for (var start = 0; start < titles.Count; start += MaxTitlesPerQuery) {
            var batch = titles.Skip(start).Take(MaxTitlesPerQuery).ToList();
            using var doc = await PostFormAsync(new Dictionary<string, string> {
                ["action"] = "query",
                ["prop"] = "revisions",
                ["rvprop"] = "sha1|size",
                ["titles"] = string.Join('|', batch),
            }, ReadTimeout, ct).ConfigureAwait(false);
            var query = doc.RootElement.GetProperty("query");

            // MediaWiki answers with its own form of each title; map it back to the one asked for.
            var askedFor = batch.ToDictionary(t => t, t => t, StringComparer.Ordinal);
            if (query.TryGetProperty("normalized", out var normalized)) {
                foreach (var n in normalized.EnumerateArray()) {
                    askedFor[n.GetProperty("to").GetString()!] = n.GetProperty("from").GetString()!;
                }
            }
            foreach (var page in query.GetProperty("pages").EnumerateArray()) {
                var title = page.GetProperty("title").GetString()!;
                var key = askedFor.TryGetValue(title, out var original) ? original : title;
                if (page.TryGetProperty("missing", out _) || !page.TryGetProperty("revisions", out var revisions)) {
                    result[key] = new PageRevisionInfo(title, false, null, 0);
                    continue;
                }
                var rev = revisions[0];
                result[key] = new PageRevisionInfo(
                    title,
                    true,
                    rev.TryGetProperty("sha1", out var sha1) ? sha1.GetString() : null,
                    rev.TryGetProperty("size", out var size) ? size.GetInt64() : 0);
            }
        }
        return result;
    }

    /// <summary>
    /// Every page whose title starts with "<paramref name="baseTitle"/>/", in the base title's
    /// namespace, with its redirect flag. Works without logging in.
    /// </summary>
    public async Task<IReadOnlyList<SubpageInfo>> GetSubpagesAsync(string baseTitle, CancellationToken ct) {
        using var nsDoc = await PostFormAsync(new Dictionary<string, string> {
            ["action"] = "query",
            ["titles"] = baseTitle,
        }, ReadTimeout, ct).ConfigureAwait(false);
        var basePage = nsDoc.RootElement.GetProperty("query").GetProperty("pages")[0];
        var ns = basePage.GetProperty("ns").GetInt32();
        var fullTitle = basePage.GetProperty("title").GetString() ?? baseTitle;
        // allpages takes the prefix without the namespace: "Beastie Bot/Draft 2026/".
        var prefix = (ns == 0 ? fullTitle : fullTitle[(fullTitle.IndexOf(':') + 1)..]) + "/";

        var result = new List<SubpageInfo>();
        var fields = new Dictionary<string, string> {
            ["action"] = "query",
            ["list"] = "allpages",
            ["apnamespace"] = ns.ToString(),
            ["apprefix"] = prefix,
            ["aplimit"] = "500",
        };
        var nonRedirects = new HashSet<string>(StringComparer.Ordinal);
        foreach (var filter in new[] { "nonredirects", "redirects" }) {
            fields["apfilterredir"] = filter;
            fields.Remove("apcontinue");
            while (true) {
                using var doc = await PostFormAsync(new Dictionary<string, string>(fields), ReadTimeout, ct).ConfigureAwait(false);
                foreach (var page in doc.RootElement.GetProperty("query").GetProperty("allpages").EnumerateArray()) {
                    var title = page.GetProperty("title").GetString()!;
                    result.Add(new SubpageInfo(title, filter == "redirects"));
                }
                if (doc.RootElement.TryGetProperty("continue", out var cont) && cont.TryGetProperty("apcontinue", out var next)) {
                    fields["apcontinue"] = next.GetString()!;
                } else {
                    break;
                }
            }
        }
        return result;
    }

    /// <summary>The current text of each page, keyed by the title as given; null for a missing page. Works without logging in.</summary>
    public async Task<IReadOnlyDictionary<string, string?>> GetTextsAsync(IReadOnlyList<string> titles, CancellationToken ct) {
        var result = new Dictionary<string, string?>(StringComparer.Ordinal);
        // Full page text can be large, so a few titles per request.
        const int batchSize = 10;
        for (var start = 0; start < titles.Count; start += batchSize) {
            var batch = titles.Skip(start).Take(batchSize).ToList();
            using var doc = await PostFormAsync(new Dictionary<string, string> {
                ["action"] = "query",
                ["prop"] = "revisions",
                ["rvprop"] = "content",
                ["rvslots"] = "main",
                ["titles"] = string.Join('|', batch),
            }, ReadTimeout, ct).ConfigureAwait(false);
            var query = doc.RootElement.GetProperty("query");
            var askedFor = batch.ToDictionary(t => t, t => t, StringComparer.Ordinal);
            if (query.TryGetProperty("normalized", out var normalized)) {
                foreach (var n in normalized.EnumerateArray()) {
                    askedFor[n.GetProperty("to").GetString()!] = n.GetProperty("from").GetString()!;
                }
            }
            foreach (var page in query.GetProperty("pages").EnumerateArray()) {
                var title = page.GetProperty("title").GetString()!;
                var key = askedFor.TryGetValue(title, out var original) ? original : title;
                result[key] = page.TryGetProperty("revisions", out var revisions)
                    ? revisions[0].GetProperty("slots").GetProperty("main").GetProperty("content").GetString()
                    : null;
            }
        }
        return result;
    }

    /// <summary>
    /// Moves a page with its history. MediaWiki leaves a redirect at the old title unless the account
    /// may suppress it; the command does not ask to. Fails if the new title already exists.
    /// </summary>
    public async Task<EditOutcome> MoveAsync(string from, string to, string reason, CancellationToken ct) {
        if (_csrfToken is null) {
            throw new InvalidOperationException("Log in before moving pages.");
        }

        using var doc = await PostFormAsync(new Dictionary<string, string> {
            ["action"] = "move",
            ["from"] = from,
            ["to"] = to,
            ["reason"] = reason,
            ["assert"] = "user",
            ["watchlist"] = "nochange",
            ["token"] = _csrfToken,
        }, ReadTimeout, ct).ConfigureAwait(false);
        var root = doc.RootElement;
        if (root.TryGetProperty("error", out var error)) {
            return new EditOutcome(EditStatus.Failed, DescribeError(error));
        }
        return new EditOutcome(EditStatus.Updated);
    }

    /// <summary>
    /// The current text of an article, or null when there is no such page, with the account's state.
    /// Works without logging in. After logging in, it fails if the session has ended.
    /// </summary>
    public async Task<(LivePage? Page, AccountState Account)> ReadForEditAsync(string title, CancellationToken ct) {
        var fields = new Dictionary<string, string> {
            ["action"] = "query",
            ["prop"] = "revisions|info",
            ["rvprop"] = "ids|timestamp|content",
            ["rvslots"] = "main",
            ["meta"] = "userinfo",
            ["uiprop"] = "hasmsg|blockinfo",
            ["curtimestamp"] = "1",
            ["titles"] = title,
        };
        if (LoggedInAs is not null) {
            fields["assertuser"] = LoggedInAs;
        }
        using var doc = await PostFormAsync(fields, ReadTimeout, ct).ConfigureAwait(false);
        var root = doc.RootElement;
        if (root.TryGetProperty("error", out var error)) {
            throw new HttpRequestException(DescribeError(error));
        }
        var query = root.GetProperty("query");
        var user = query.GetProperty("userinfo");
        var account = new AccountState(
            user.TryGetProperty("messages", out var messages) && messages.ValueKind == JsonValueKind.True,
            user.TryGetProperty("blockid", out _));
        var page = query.GetProperty("pages")[0];
        if (!page.TryGetProperty("revisions", out var revisions)) {
            return (null, account);
        }
        var revision = revisions[0];
        return (new LivePage(
            page.GetProperty("title").GetString()!,
            revision.GetProperty("revid").GetInt64(),
            revision.GetProperty("timestamp").GetString()!,
            root.GetProperty("curtimestamp").GetString()!,
            revision.GetProperty("slots").GetProperty("main").GetProperty("content").GetString()!,
            page.TryGetProperty("redirect", out var redirect) && redirect.ValueKind == JsonValueKind.True), account);
    }

    /// <summary>
    /// Saves a change to an article read with ReadForEditAsync. MediaWiki refuses it (code
    /// "editconflict") when someone has edited the same part since, and when the article was deleted
    /// ("missingtitle"). The edit is marked as a bot's when the account has the bot right.
    /// </summary>
    public Task<EditOutcome> EditExistingAsync(LivePage page, string text, string summary, CancellationToken ct) =>
        SaveAsync(page.Title, text, summary, new Dictionary<string, string> {
            ["baserevid"] = page.RevisionId.ToString(System.Globalization.CultureInfo.InvariantCulture),
            ["basetimestamp"] = page.RevisionTimestamp,
            ["starttimestamp"] = page.ReadAt,
            ["nocreate"] = "1",
            ["bot"] = "1",
            ["assertuser"] = LoggedInAs ?? throw new InvalidOperationException("Log in before editing."),
        }, ct);

    public Task<EditOutcome> EditAsync(string title, string text, string summary, CancellationToken ct) =>
        SaveAsync(title, text, summary, [], ct);

    private async Task<EditOutcome> SaveAsync(string title, string text, string summary, Dictionary<string, string> guards, CancellationToken ct) {
        if (_csrfToken is null) {
            throw new InvalidOperationException("Log in before editing.");
        }

        var fields = new Dictionary<string, string> {
            ["action"] = "edit",
            ["title"] = title,
            ["text"] = text,
            ["summary"] = summary,
            ["assert"] = "user",
            ["watchlist"] = "nochange",
            ["md5"] = Convert.ToHexString(MD5.HashData(Encoding.UTF8.GetBytes(text))).ToLowerInvariant(),
        };
        foreach (var (name, value) in guards) {
            fields[name] = value;
        }
        // The token goes last, so a request cut off in transit cannot save a truncated page.
        fields["token"] = _csrfToken;

        JsonDocument doc;
        try {
            doc = await PostMultipartAsync(fields, EditTimeout, ct).ConfigureAwait(false);
        }
        catch (TimeoutException) {
            // The save can finish on the server after the response times out. Check before reporting
            // a failure, so the run does not post the page twice or report a saved page as failed.
            await Task.Delay(TimeSpan.FromSeconds(15), ct).ConfigureAwait(false);
            var after = await GetLatestRevisionsAsync(new[] { title }, ct).ConfigureAwait(false);
            var expected = DraftPageBuilder.Sha1Hex(DraftPageBuilder.Normalize(text));
            return after.TryGetValue(title, out var info) && info.Sha1 == expected
                ? new EditOutcome(EditStatus.Updated, "saved, but the response timed out")
                : new EditOutcome(EditStatus.Failed, $"no response after {EditTimeout.TotalMinutes:0} minutes, and the page does not have the new text");
        }

        using (doc) {
            var root = doc.RootElement;
            if (root.TryGetProperty("error", out var error)) {
                return new EditOutcome(EditStatus.Failed, DescribeError(error), CodeOf(error));
            }
            var edit = root.GetProperty("edit");
            if (edit.GetProperty("result").GetString() != "Success") {
                return new EditOutcome(EditStatus.Failed, DescribeFailure(edit), CodeOf(edit));
            }
            if (edit.TryGetProperty("nochange", out _)) {
                return new EditOutcome(EditStatus.Unchanged);
            }
            return new EditOutcome(edit.TryGetProperty("new", out _) ? EditStatus.Created : EditStatus.Updated,
                RevisionId: edit.TryGetProperty("newrevid", out var revision) ? revision.GetInt64() : null);
        }
    }

    private static string? CodeOf(JsonElement failure) => failure.TryGetProperty("code", out var code) ? code.GetString() : null;

    private static string DescribeError(JsonElement error) {
        var code = error.TryGetProperty("code", out var c) ? c.GetString() : "error";
        var info = error.TryGetProperty("info", out var i) ? i.GetString() : null;
        return info is null ? code ?? "error" : $"{code}: {info}";
    }

    // A save refused by an edit filter, the spam blacklist or a captcha comes back as result=Failure.
    private static string DescribeFailure(JsonElement edit) {
        if (edit.TryGetProperty("code", out var code)) {
            var info = edit.TryGetProperty("info", out var i) ? i.GetString() : null;
            return info is null ? code.GetString() ?? "Failure" : $"{code.GetString()}: {info}";
        }
        if (edit.TryGetProperty("captcha", out _)) {
            return "captcha required";
        }
        if (edit.TryGetProperty("spamblacklist", out var spam)) {
            return $"spam blacklist: {spam.GetString()}";
        }
        return edit.GetRawText();
    }

    private Task<JsonDocument> GetAsync(string query, CancellationToken ct) =>
        SendAsync(() => new HttpRequestMessage(HttpMethod.Get, $"{_endpoint}?{query}&format=json&formatversion=2"), ReadTimeout, ct);

    private Task<JsonDocument> PostFormAsync(Dictionary<string, string> fields, TimeSpan timeout, CancellationToken ct) =>
        SendAsync(() => new HttpRequestMessage(HttpMethod.Post, _endpoint) {
            Content = new FormUrlEncodedContent(WithFormat(fields)),
        }, timeout, ct);

    // Multipart, as the API documentation recommends for large text: no 3x size from URL encoding.
    private Task<JsonDocument> PostMultipartAsync(Dictionary<string, string> fields, TimeSpan timeout, CancellationToken ct) =>
        SendAsync(() => {
            var content = new MultipartFormDataContent();
            foreach (var (name, value) in WithFormat(fields)) {
                content.Add(new StringContent(value, Encoding.UTF8), name);
            }
            return new HttpRequestMessage(HttpMethod.Post, _endpoint) { Content = content };
        }, timeout, ct);

    // Format and maxlag go before the caller's fields so the token stays last.
    private static IEnumerable<KeyValuePair<string, string>> WithFormat(Dictionary<string, string> fields) {
        yield return new("format", "json");
        yield return new("formatversion", "2");
        yield return new("maxlag", MaxLagSeconds.ToString());
        foreach (var field in fields) {
            yield return field;
        }
    }

    // Retries replica lag (error code maxlag), rate limiting and 5xx responses. A request that runs
    // past its timeout throws TimeoutException and is not retried here: for an edit, the caller has
    // to find out whether it was saved first.
    private async Task<JsonDocument> SendAsync(Func<HttpRequestMessage> requestFactory, TimeSpan timeout, CancellationToken ct) {
        const int maxAttempts = 8;
        var delay = TimeSpan.FromSeconds(5);
        for (var attempt = 1; ; attempt++) {
            using var request = requestFactory();
            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeoutCts.CancelAfter(timeout);
            HttpResponseMessage response;
            string payload;
            try {
                response = await _http.SendAsync(request, timeoutCts.Token).ConfigureAwait(false);
                payload = await response.Content.ReadAsStringAsync(timeoutCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested) {
                throw new TimeoutException($"No response from {_endpoint.Host} within {timeout.TotalSeconds:0} seconds.");
            }

            using (response) {
                var retryAfter = response.Headers.RetryAfter?.Delta;
                if ((int)response.StatusCode == 429 || (int)response.StatusCode >= 500) {
                    if (attempt >= maxAttempts) {
                        throw new HttpRequestException($"{(int)response.StatusCode} {response.ReasonPhrase} from {_endpoint.Host} after {attempt} attempts.");
                    }
                    await Task.Delay(retryAfter ?? delay, ct).ConfigureAwait(false);
                    delay = TimeSpan.FromSeconds(Math.Min(delay.TotalSeconds * 2, 120));
                    continue;
                }
                response.EnsureSuccessStatusCode();

                var doc = JsonDocument.Parse(payload);
                if (doc.RootElement.TryGetProperty("error", out var error)
                    && error.TryGetProperty("code", out var code)
                    && code.GetString() is "maxlag" or "ratelimited"
                    && attempt < maxAttempts) {
                    doc.Dispose();
                    var wait = code.GetString() == "ratelimited" ? TimeSpan.FromSeconds(60) : retryAfter ?? delay;
                    await Task.Delay(wait, ct).ConfigureAwait(false);
                    delay = TimeSpan.FromSeconds(Math.Min(delay.TotalSeconds * 2, 120));
                    continue;
                }
                return doc;
            }
        }
    }

    public void Dispose() => _http.Dispose();
}
