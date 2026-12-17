using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using BeastieBot3.Configuration;
using BeastieBot3.Wikipedia;

namespace BeastieBot3.Tests;

// The loop of `wikipedia update-taxobox-status`, its log, and the requests WikipediaEditClient sends for it.
public class TaxoboxStatusRunnerTests {
    private static readonly AccountState Fine = new(HasMessages: false, Blocked: false);

    private sealed class Articles : ITaxoboxArticles {
        public Dictionary<string, LivePage> Pages { get; } = [];
        public AccountState Account { get; set; } = Fine;
        public Queue<EditOutcome> Outcomes { get; } = [];
        public List<string> Read { get; } = [];
        public List<(LivePage Page, string Text, string Summary)> Saved { get; } = [];
        public Action? OnSave { get; set; }

        public Task<(LivePage? Page, AccountState Account)> ReadForEditAsync(string title, CancellationToken ct) {
            Read.Add(title);
            return Task.FromResult((Pages.GetValueOrDefault(title), Account));
        }

        public Task<EditOutcome> EditExistingAsync(LivePage page, string text, string summary, CancellationToken ct) {
            Saved.Add((page, text, summary));
            OnSave?.Invoke();
            return Task.FromResult(Outcomes.Count > 0 ? Outcomes.Dequeue() : new EditOutcome(EditStatus.Updated, RevisionId: page.RevisionId + 1));
        }
    }

    private static LivePage Page(string title, string text = "old", bool redirect = false) => new(title, 100, "2026-12-17T01:00:00Z", "2026-12-17T02:00:00Z", text, redirect);

    private static TaxoboxEditPlan PlanOf(LivePage page, long taxonId) => page.Text == "old"
        ? new TaxoboxEditPlan(page.Title, page.RevisionId, TaxoboxEditBucket.Ready, []) { NewText = "new", EditSummary = "summary", StatusBefore = "VU", StatusAfter = "EN" }
        : new TaxoboxEditPlan(page.Title, page.RevisionId, page.Text == "held" ? TaxoboxEditBucket.Held : TaxoboxEditBucket.UpToDate, page.Text == "held" ? [TaxoboxEditReason.Extinct] : []);

    private static Articles With(params LivePage[] pages) {
        var articles = new Articles();
        foreach (var page in pages) {
            articles.Pages[page.Title] = page;
        }
        return articles;
    }

    private static async Task<(string? Stopped, List<TaxoboxRunRow> Rows)> Run(Articles articles, int limit = 100, bool save = true, Func<TaxoboxEditPlan, bool>? wanted = null, CancellationToken ct = default) {
        var rows = new List<TaxoboxRunRow>();
        var runner = new TaxoboxStatusRunner(articles, PlanOf, wanted ?? (_ => true), (_, token) => {
            token.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        });
        var stopped = await runner.RunAsync(articles.Pages.Keys.Append("Missing").Select((t, i) => new TaxoboxEditCandidate(t, i + 1)), limit, save, TimeSpan.Zero, rows.Add, ct);
        return (stopped, rows);
    }

    [Fact]
    public async Task OnlyAReadyPlanOfTheCurrentTextIsSaved() {
        var articles = With(Page("A"), Page("B", "current"), Page("C", "held"), Page("D", redirect: true));
        var (stopped, rows) = await Run(articles);
        Assert.Null(stopped);
        Assert.Equal(["A"], articles.Saved.Select(s => s.Page.Title));
        Assert.Equal(("new", "summary"), (articles.Saved[0].Text, articles.Saved[0].Summary));
        Assert.Equal([TaxoboxRunResult.Saved, TaxoboxRunResult.NotEdited, TaxoboxRunResult.NotEdited, TaxoboxRunResult.NotEdited, TaxoboxRunResult.NotEdited], rows.Select(r => r.Result));
        Assert.Equal((100L, 101L), (rows[0].RevisionBefore, rows[0].RevisionAfter));
    }

    [Fact]
    public async Task WithoutSavingNothingIsSavedAndMessagesDoNotStopIt() {
        var articles = With(Page("A"), Page("B"));
        articles.Account = new AccountState(HasMessages: true, Blocked: false);
        var (stopped, rows) = await Run(articles, limit: 1, save: false);
        Assert.Null(stopped);
        Assert.Empty(articles.Saved);
        Assert.Equal(TaxoboxRunResult.WouldSave, Assert.Single(rows).Result);
    }

    [Fact]
    public async Task TheLimitCountsSavedEdits() {
        var articles = With(Page("A", "current"), Page("B"), Page("C"), Page("D"));
        await Run(articles, limit: 2);
        Assert.Equal(["B", "C"], articles.Saved.Select(s => s.Page.Title));
        Assert.Equal(["A", "B", "C"], articles.Read);
    }

    [Theory]
    [InlineData(true, false, "new message")]
    [InlineData(false, true, "blocked")]
    public async Task AMessageOrABlockStopsTheRunBeforeSaving(bool message, bool blocked, string reason) {
        var articles = With(Page("A"));
        articles.Account = new AccountState(message, blocked);
        var (stopped, _) = await Run(articles);
        Assert.Contains(reason, stopped);
        Assert.Empty(articles.Saved);
    }

    [Fact]
    public async Task AnEditConflictIsLeftAloneAndTheRunCarriesOn() {
        var articles = With(Page("A"), Page("B"));
        articles.Outcomes.Enqueue(new EditOutcome(EditStatus.Failed, "editconflict: Edit conflict", "editconflict"));
        var (stopped, rows) = await Run(articles);
        Assert.Null(stopped);
        Assert.Equal([TaxoboxRunResult.Conflict, TaxoboxRunResult.Saved], rows.Take(2).Select(r => r.Result));
        Assert.Equal(["A", "B"], articles.Saved.Select(s => s.Page.Title));
    }

    [Fact]
    public async Task ThreeFailuresInARowStopTheRun() {
        var articles = With(Page("A"), Page("B"), Page("C"), Page("D"), Page("E"), Page("F"));
        var failed = new EditOutcome(EditStatus.Failed, "protectedpage: no", "protectedpage");
        foreach (var outcome in new[] { failed, failed, new EditOutcome(EditStatus.Updated), failed, failed, failed }) {
            articles.Outcomes.Enqueue(outcome);
        }
        var (stopped, _) = await Run(articles);
        Assert.Contains("3 saves failed in a row", stopped);
        Assert.Equal(6, articles.Saved.Count);
    }

    [Theory]
    [InlineData("assertnameduserfailed")]
    [InlineData("blocked")]
    [InlineData("readonly")]
    public async Task AnErrorAboutTheAccountOrTheWikiStopsTheRun(string code) {
        var articles = With(Page("A"), Page("B"));
        articles.Outcomes.Enqueue(new EditOutcome(EditStatus.Failed, code, code));
        Assert.Contains(code, (await Run(articles)).Stopped);
        Assert.Single(articles.Saved);
    }

    [Fact]
    public async Task CtrlCWaitsForTheSaveAndReportsIt() {
        using var cts = new CancellationTokenSource();
        var articles = With(Page("A"), Page("B"));
        articles.OnSave = cts.Cancel;
        var (stopped, rows) = await Run(articles, ct: cts.Token);
        Assert.Contains("Ctrl+C", stopped);
        Assert.Equal(TaxoboxRunResult.Saved, Assert.Single(rows).Result);
    }

    [Fact]
    public async Task EditsNotChosenForTheRunAreNotSaved() {
        var articles = With(Page("A"));
        await Run(articles, wanted: _ => false);
        Assert.Empty(articles.Saved);
    }

    [Theory]
    [InlineData(false, null, true)]
    [InlineData(true, 50, true)]
    [InlineData(true, null, false)]
    [InlineData(true, 0, false)]
    public void SavingNeedsALimit(bool apply, int? limit, bool valid) =>
        Assert.Equal(valid, new WikipediaUpdateTaxoboxStatusCommand.Settings { Apply = apply, Limit = limit }.Validate().Successful);

    [Fact]
    public void OtherCitationsAreLeftOutUnlessAskedFor() {
        static TaxoboxEditPlan Edit(StatusCitationForm form, bool citation, bool category) =>
            new("Aus bus", 1, TaxoboxEditBucket.Ready, []) { Form = form, CitationChanged = citation, CategoryChanged = category };
        var standard = new WikipediaUpdateTaxoboxStatusCommand.Settings();
        Assert.True(WikipediaUpdateTaxoboxStatusCommand.IsWanted(standard, Edit(StatusCitationForm.CiteIucn, citation: true, category: false)));
        Assert.True(WikipediaUpdateTaxoboxStatusCommand.IsWanted(standard, Edit(StatusCitationForm.PlainText, citation: false, category: true)));
        foreach (var form in new[] { StatusCitationForm.OtherTemplate, StatusCitationForm.PlainText, StatusCitationForm.DefinedElsewhere }) {
            Assert.False(WikipediaUpdateTaxoboxStatusCommand.IsWanted(standard, Edit(form, citation: true, category: true)));
            Assert.True(WikipediaUpdateTaxoboxStatusCommand.IsWanted(new() { OtherCitations = true }, Edit(form, citation: true, category: false)));
            Assert.True(WikipediaUpdateTaxoboxStatusCommand.IsWanted(new() { Title = "Aus bus" }, Edit(form, citation: true, category: false)));
        }
        Assert.False(WikipediaUpdateTaxoboxStatusCommand.IsWanted(new() { CategoryChanges = true }, Edit(StatusCitationForm.CiteIucn, citation: true, category: false)));
    }

    // ---------------------------------------------------------------- the log

    [Fact]
    public void TheLogKeepsTheTaxaEditedInEarlierRunsAndRefusesASecondRun() {
        var directory = Directory.CreateTempSubdirectory("taxobox-log");
        try {
            var path = TaxoboxEditLog.PathFor(directory.FullName, "2026-2");
            var row = new TaxoboxRunRow(new TaxoboxEditCandidate("Aus bus, \"the beetle\"", 5), TaxoboxRunResult.Saved, "", PlanOf(Page("Aus bus"), 5), 100, 101);
            using (var log = TaxoboxEditLog.Open(path)) {
                Assert.Empty(log.EditedTaxa);
                log.Add(row, new DateTime(2026, 12, 18, 1, 2, 3, DateTimeKind.Utc));
                Assert.ThrowsAny<IOException>(() => TaxoboxEditLog.Open(path));
            }
            using (var log = TaxoboxEditLog.Open(path)) {
                Assert.Equal([5L], log.EditedTaxa);
                log.Add(row with { Candidate = new TaxoboxEditCandidate("Cus dus", 7) }, DateTime.UtcNow);
            }
            Assert.Equal([5L, 7L], TaxoboxEditLog.ReadEditedTaxa(path).Order());
            var lines = File.ReadAllLines(path);
            Assert.Equal(3, lines.Length);
            Assert.StartsWith("2026-12-18T01:02:03Z,\"Aus bus, \"\"the beetle\"\"\",5,VU,EN,", lines[1]);
        } finally {
            directory.Delete(recursive: true);
        }
    }

    // ---------------------------------------------------------------- the edit client

    private sealed class FakeWiki : HttpMessageHandler {
        public List<string> Bodies { get; } = [];
        public Queue<string> Answers { get; } = [];

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct) {
            Bodies.Add(request.RequestUri!.Query + (request.Content is null ? "" : Uri.UnescapeDataString((await request.Content.ReadAsStringAsync(ct)).Replace('+', ' '))));
            return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(Answers.Dequeue()) };
        }
    }

    private static readonly WikipediaConfiguration Configuration = new(new Uri("https://wiki.test/w/api.php"), new Uri("https://wiki.test/rest/"), "Test/1.0",
        TimeSpan.FromSeconds(5), TimeSpan.Zero, TimeSpan.Zero);

    private static async Task<WikipediaEditClient> LoggedIn(FakeWiki wiki) {
        wiki.Answers.Enqueue("""{"query":{"tokens":{"logintoken":"LT"}}}""");
        wiki.Answers.Enqueue("""{"login":{"result":"Success","lgusername":"Test Bot"}}""");
        wiki.Answers.Enqueue("""{"query":{"tokens":{"csrftoken":"CSRF"}}}""");
        var client = new WikipediaEditClient(Configuration, wiki);
        Assert.Null(await client.LoginAsync("Test Bot@x", "test", default));
        wiki.Bodies.Clear();
        return client;
    }

    [Fact]
    public async Task ReadingGivesTheTextItsRevisionAndTheAccountsState() {
        var wiki = new FakeWiki();
        using var client = await LoggedIn(wiki);
        wiki.Answers.Enqueue("""{"curtimestamp":"2026-12-18T02:00:00Z","query":{"userinfo":{"id":1,"name":"Test Bot","messages":true},"pages":[{"pageid":9,"title":"Aus bus","revisions":[{"revid":123,"timestamp":"2026-12-17T01:00:00Z","slots":{"main":{"content":"text"}}}]}]}}""");
        var (page, account) = await client.ReadForEditAsync("Aus bus", default);
        Assert.Equal(new LivePage("Aus bus", 123, "2026-12-17T01:00:00Z", "2026-12-18T02:00:00Z", "text", false), page);
        Assert.Equal(new AccountState(HasMessages: true, Blocked: false), account);
        Assert.Contains("assertuser=Test Bot", wiki.Bodies[0]);

        wiki.Answers.Enqueue("""{"curtimestamp":"2026-12-18T02:00:00Z","query":{"userinfo":{"id":1,"name":"Test Bot","messages":false,"blockid":4},"pages":[{"title":"Gone","missing":true}]}}""");
        Assert.Equal((null, new AccountState(false, Blocked: true)), await client.ReadForEditAsync("Gone", default));
    }

    [Fact]
    public async Task ASaveNamesTheRevisionItWasMadeFromAndCannotCreateAPage() {
        var wiki = new FakeWiki();
        using var client = await LoggedIn(wiki);
        wiki.Answers.Enqueue("""{"edit":{"result":"Success","pageid":9,"title":"Aus bus","oldrevid":123,"newrevid":124}}""");
        Assert.Equal(new EditOutcome(EditStatus.Updated, RevisionId: 124), await client.EditExistingAsync(Page("Aus bus"), "new text", "summary", default));
        foreach (var (name, value) in new[] { ("baserevid", "100"), ("basetimestamp", "2026-12-17T01:00:00Z"), ("starttimestamp", "2026-12-17T02:00:00Z"), ("nocreate", "1"), ("bot", "1"), ("assertuser", "Test Bot"), ("title", "Aus bus"), ("text", "new text") }) {
            Assert.Matches($"name=\"?{name}\"?\\s+{System.Text.RegularExpressions.Regex.Escape(value)}\\s", wiki.Bodies[0]);
        }
        Assert.Matches("CSRF\\s+--[^\\n]*--\\s*$", wiki.Bodies[0]);

        wiki.Answers.Enqueue("""{"error":{"code":"editconflict","info":"Edit conflict: Aus bus."}}""");
        var conflict = await client.EditExistingAsync(Page("Aus bus"), "new text", "summary", default);
        Assert.Equal((EditStatus.Failed, "editconflict"), (conflict.Status, conflict.Code));
    }

    [Fact]
    public async Task SavingWithoutLoggingInIsRefused() {
        using var client = new WikipediaEditClient(Configuration, new FakeWiki());
        await Assert.ThrowsAsync<InvalidOperationException>(() => client.EditExistingAsync(Page("Aus bus"), "new", "summary", default));
    }
}
