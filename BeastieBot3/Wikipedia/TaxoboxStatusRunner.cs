using System.Globalization;
using System.Net.Http;
using System.Security.Cryptography;
using System.Text;
using CsvHelper;

// The loop of `wikipedia update-taxobox-status`. For each candidate it reads the article from
// Wikipedia, plans the edit from that text with TaxoboxStatusPlanner, and saves it only when the plan
// is ready. The candidate list says which articles to read; nothing in it is used as an edit.
//
// The run stops when the account's talk page has a new message or the account is blocked, so an
// editor can stop the bot, and after MaxFailuresInARow failed saves.

namespace BeastieBot3.Wikipedia;

internal sealed record TaxoboxEditCandidate(string Title, long TaxonId);

internal enum TaxoboxRunResult {
    /// Saved to Wikipedia.
    Saved,
    /// Ready, in a run that does not save.
    WouldSave,
    /// The article is up to date, or the plan is not ready (Detail).
    NotEdited,
    /// Someone edited the article between reading and saving it. Nothing was saved.
    Conflict,
    /// Wikipedia refused the save (Detail).
    Failed,
}

internal sealed record TaxoboxRunRow(TaxoboxEditCandidate Candidate, TaxoboxRunResult Result, string Detail, TaxoboxEditPlan? Plan, long? RevisionBefore, long? RevisionAfter);

/// What the runner needs from Wikipedia.
internal interface ITaxoboxArticles {
    Task<(LivePage? Page, AccountState Account)> ReadForEditAsync(string title, CancellationToken ct);
    Task<EditOutcome> EditExistingAsync(LivePage page, string text, string summary, CancellationToken ct);
}

internal sealed class TaxoboxStatusRunner {
    internal const int MaxFailuresInARow = 3;

    private readonly ITaxoboxArticles _articles;
    private readonly Func<LivePage, long, TaxoboxEditPlan> _plan;
    private readonly Func<TaxoboxEditPlan, bool> _wanted;
    private readonly Func<TimeSpan, CancellationToken, Task> _wait;

    /// wanted: which ready edits this run makes (by kind and citation form).
    public TaxoboxStatusRunner(ITaxoboxArticles articles, Func<LivePage, long, TaxoboxEditPlan> plan, Func<TaxoboxEditPlan, bool> wanted,
        Func<TimeSpan, CancellationToken, Task>? wait = null) {
        _articles = articles;
        _plan = plan;
        _wanted = wanted;
        _wait = wait ?? Task.Delay;
    }

    /// Returns why the run stopped early, or null when it reached the limit or the end of the list.
    /// limit: the most edits to make. onRow is called after each article, before the next is read.
    public async Task<string?> RunAsync(IEnumerable<TaxoboxEditCandidate> candidates, int limit, bool save, TimeSpan delay,
        Action<TaxoboxRunRow> onRow, CancellationToken ct) {
        var (edits, failures) = (0, 0);
        foreach (var candidate in candidates) {
            if (edits >= limit) {
                return null;
            }
            if (ct.IsCancellationRequested) {
                return "stopped with Ctrl+C";
            }
            LivePage? page;
            AccountState account;
            try {
                (page, account) = await _articles.ReadForEditAsync(candidate.Title, ct).ConfigureAwait(false);
            } catch (OperationCanceledException) when (ct.IsCancellationRequested) {
                return "stopped with Ctrl+C";
            } catch (Exception ex) when (ex is HttpRequestException or TimeoutException) {
                return $"could not read {candidate.Title}: {ex.Message}";
            }
            if (save && account.Blocked) {
                return "the bot's account is blocked";
            }
            if (save && account.HasMessages) {
                return "the bot's talk page has a new message. Read it while logged in as the bot, then run the command again";
            }
            void Report(TaxoboxRunResult result, string detail, TaxoboxEditPlan? plan = null, long? after = null) =>
                onRow(new TaxoboxRunRow(candidate, result, detail, plan, page?.RevisionId, after));
            if (page is null) {
                Report(TaxoboxRunResult.NotEdited, "The article does not exist");
                continue;
            }
            if (page.IsRedirect) {
                Report(TaxoboxRunResult.NotEdited, "The title is now a redirect");
                continue;
            }
            var plan = _plan(page, candidate.TaxonId);
            if (plan.Bucket != TaxoboxEditBucket.Ready || plan.NewText is null || plan.EditSummary is null) {
                Report(TaxoboxRunResult.NotEdited, plan.Bucket switch {
                    TaxoboxEditBucket.UpToDate => "Up to date",
                    TaxoboxEditBucket.NoIucnStatus => "No IUCN status in the taxobox",
                    _ => string.Join("; ", plan.Reasons.Select(TaxoboxStatusReport.Describe)),
                }, plan);
                continue;
            }
            if (!_wanted(plan)) {
                Report(TaxoboxRunResult.NotEdited, "Not one of the edits chosen for this run", plan);
                continue;
            }
            if (!save) {
                edits++;
                Report(TaxoboxRunResult.WouldSave, string.Empty, plan);
                continue;
            }

            // Ctrl+C waits for a save that has started, so the log always says whether it was made.
            EditOutcome outcome;
            try {
                outcome = await _articles.EditExistingAsync(page, plan.NewText, plan.EditSummary, CancellationToken.None).ConfigureAwait(false);
            } catch (Exception ex) when (ex is HttpRequestException or TimeoutException) {
                Report(TaxoboxRunResult.Failed, ex.Message, plan);
                return $"could not save {candidate.Title}: {ex.Message}. Check the article's history before running the command again";
            }
            if (outcome.Status is EditStatus.Updated) {
                edits++;
                failures = 0;
                Report(TaxoboxRunResult.Saved, outcome.Message ?? string.Empty, plan, outcome.RevisionId);
            } else if (outcome.Code == "editconflict") {
                Report(TaxoboxRunResult.Conflict, "Someone edited the article at the same time", plan);
            } else if (outcome.Status is EditStatus.Unchanged) {
                Report(TaxoboxRunResult.NotEdited, "Wikipedia found no change to save", plan);
            } else {
                Report(TaxoboxRunResult.Failed, outcome.Message ?? "failed", plan);
                if (StopsTheRun(outcome.Code)) {
                    return $"Wikipedia refused the save: {outcome.Message}";
                }
                if (++failures >= MaxFailuresInARow) {
                    return $"{MaxFailuresInARow} saves failed in a row. The last one: {outcome.Message}";
                }
            }
            if (edits < limit) {
                try {
                    await _wait(delay, ct).ConfigureAwait(false);
                } catch (OperationCanceledException) {
                    return "stopped with Ctrl+C";
                }
            }
        }
        return null;
    }

    // Errors about the account or the whole wiki, which the next article would give too.
    private static bool StopsTheRun(string? code) => code is not null && (code.StartsWith("assert", StringComparison.Ordinal)
        || code.Contains("blocked", StringComparison.Ordinal) || code is "badtoken" or "notoken" or "readonly" or "permissiondenied" or "writeapidenied" or "ratelimited" or "maxlag" or "captcha");

    /// The same order on every run, unrelated to the titles, so the first edits are a mixed sample of the list.
    internal static IEnumerable<TaxoboxEditCandidate> Shuffled(IEnumerable<TaxoboxEditCandidate> candidates) =>
        candidates.OrderBy(c => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(c.Title))), StringComparer.Ordinal);
}

/// The edits the bot has saved for one Red List release, in taxobox-edits-<release>.csv. An article in
/// it is not edited again for that release, so the bot never repeats an edit that someone undid.
internal sealed class TaxoboxEditLog : IDisposable {
    private static readonly string[] Header = ["saved_utc", "article", "taxon_id", "status_before", "status_after", "citation_changed", "citation_form", "revision_before", "revision_after", "edit_summary"];

    private readonly StreamWriter _writer;
    private readonly CsvWriter _csv;

    private TaxoboxEditLog(StreamWriter writer, IReadOnlySet<long> edited) {
        _writer = writer;
        _csv = new CsvWriter(writer, CultureInfo.InvariantCulture);
        EditedTaxa = edited;
    }

    public IReadOnlySet<long> EditedTaxa { get; }

    public static string PathFor(string directory, string? release) => Path.Combine(directory, $"taxobox-edits-{release ?? "unknown"}.csv");

    /// The taxa in the log, for a run that does not save.
    public static IReadOnlySet<long> ReadEditedTaxa(string path) {
        if (!File.Exists(path)) {
            return new HashSet<long>();
        }
        using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read);
        return ReadEditedTaxa(stream);
    }

    private static HashSet<long> ReadEditedTaxa(Stream stream) {
        var taxa = new HashSet<long>();
        using var reader = new CsvReader(new StreamReader(stream, leaveOpen: true), CultureInfo.InvariantCulture);
        if (reader.Read() && reader.ReadHeader()) {
            while (reader.Read()) {
                taxa.Add(reader.GetField<long>("taxon_id"));
            }
        }
        return taxa;
    }

    /// Opens the log for adding to. Throws IOException while another run has it open.
    public static TaxoboxEditLog Open(string path) {
        Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(path))!);
        var stream = new FileStream(path, FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
        var edited = ReadEditedTaxa(stream);
        stream.Seek(0, SeekOrigin.End);
        var log = new TaxoboxEditLog(new StreamWriter(stream, new UTF8Encoding(false)), edited);
        if (stream.Length == 0) {
            log.Write(Header);
        }
        return log;
    }

    public void Add(TaxoboxRunRow row, DateTime savedUtc) => Write([
        savedUtc.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture), row.Candidate.Title, row.Candidate.TaxonId.ToString(CultureInfo.InvariantCulture),
        row.Plan?.StatusBefore ?? "", row.Plan?.StatusAfter ?? "", row.Plan?.CitationChanged == true ? "yes" : "no", row.Plan?.Form.ToString() ?? "",
        row.RevisionBefore?.ToString(CultureInfo.InvariantCulture) ?? "", row.RevisionAfter?.ToString(CultureInfo.InvariantCulture) ?? "", row.Plan?.EditSummary ?? "",
    ]);

    // On disk before the next article is read.
    private void Write(IEnumerable<string> fields) {
        foreach (var field in fields) {
            _csv.WriteField(field);
        }
        _csv.NextRecord();
        _csv.Flush();
        _writer.Flush();
    }

    public void Dispose() {
        _csv.Dispose();
        _writer.Dispose();
    }
}
