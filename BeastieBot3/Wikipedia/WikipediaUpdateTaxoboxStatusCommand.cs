using System.ComponentModel;
using System.Globalization;
using BeastieBot3.Configuration;
using BeastieBot3.Infrastructure;
using BeastieBot3.Site;
using BeastieBot3.Site.Data;
using CsvHelper;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Spectre.Console;
using Spectre.Console.Cli;

// `wikipedia update-taxobox-status`: Beastie Bot's taxobox task
// (Wikipedia:Bots/Requests for approval/Beastie Bot). It takes the articles of a
// `wikipedia plan-taxobox-status` report and, for each, reads the article from Wikipedia, plans the
// edit from that text and saves it (TaxoboxStatusRunner). Without --apply it saves nothing and does
// not log in. With --apply it needs --limit, the number of edits the run is allowed to make.

namespace BeastieBot3.Wikipedia;

[CommandInfo("wikipedia update-taxobox-status", CommandKind.Mutates,
    "Update the IUCN status and its citation in the taxoboxes of English Wikipedia articles. Takes the articles with a ready edit from the latest wikipedia plan-taxobox-status report, reads each one from Wikipedia again, and works out the edit from its current text. Without --apply, shows the edits and saves nothing. Saving needs the approval of the bot request on Wikipedia. The run stops when the bot's talk page has a new message.",
    Rerun = RerunEffect.Publishes,
    RerunNote = "Without --apply, the command saves nothing. With --apply, it skips the articles in taxobox-edits-<release>.csv, which lists every edit it has saved for the release, so a second run carries on and does not repeat an edit that someone undid.",
    ChangesOnlyWith = new[] { "--apply" },
    Examples = new[] {
        "wikipedia update-taxobox-status --limit 20",
        "wikipedia update-taxobox-status --title \"Crossodactylus schmidti\"",
        "wikipedia update-taxobox-status --apply --limit 50",
    })]
internal sealed class WikipediaUpdateTaxoboxStatusCommand : AsyncCommand<WikipediaUpdateTaxoboxStatusCommand.Settings> {
    private const int DefaultPreviewLimit = 20;
    private const int MinDelaySeconds = 5;

    public sealed class Settings : CommonSettings {
        [CommandOption("--apply")]
        [Description("Log in and save the edits. Needs --limit. Without it the command only shows the edits.")]
        public bool Apply { get; init; }

        [CommandOption("--limit <N>")]
        [Description("Stop after N edits. Required with --apply. Default without --apply: 20.")]
        public int? Limit { get; init; }

        [CommandOption("--report <DIR>")]
        [Description("Report folder of wikipedia plan-taxobox-status. Default: the latest one in Datastore:reports_dir.")]
        public string? ReportDirectory { get; init; }

        [CommandOption("--title <TITLE>")]
        [Description("Only this article, whatever --category-changes and --other-citations say. It must be in the report's edits.csv.")]
        public string? Title { get; init; }

        [CommandOption("--category-changes")]
        [Description("Only the edits that change the category, not those that only update the citation.")]
        public bool CategoryChanges { get; init; }

        [CommandOption("--other-citations")]
        [Description("Also the articles that cite the old assessment in another way than {{cite iucn}} in status_ref: another citation template, plain text, or a reference defined elsewhere in the article.")]
        public bool OtherCitations { get; init; }

        [CommandOption("--delay <SECONDS>")]
        [Description("Seconds to wait after each save. Default: 10. Minimum: 5.")]
        public int? DelaySeconds { get; init; }

        [CommandOption("--site-db <FILE>")]
        [Description("The public site's database. Default: Datastore:site_sqlite in paths.ini.")]
        public string? SiteDatabase { get; init; }

        // Spectre.Console calls this before the command runs.
        public override ValidationResult Validate() => Apply && Limit is not > 0
            ? ValidationResult.Error("Missing --limit: with --apply, give the number of edits to make, for example --limit 50.")
            : base.Validate();
    }

    public override async Task<int> ExecuteAsync(CommandContext context, Settings settings, CancellationToken cancellationToken) {
        _ = context;
        var limit = settings.Limit is > 0 ? settings.Limit.Value : DefaultPreviewLimit;
        var delay = TimeSpan.FromSeconds(Math.Max(MinDelaySeconds, settings.DelaySeconds ?? 10));
        var paths = settings.CreatePaths();

        var sitePath = settings.SiteDatabase ?? paths.GetSiteDatabasePath();
        if (sitePath is null) {
            AnsiConsole.MarkupLine("[red]No site database is set:[/] add site_sqlite to [[Datastore]] in paths.ini, or give --site-db.");
            return -1;
        }
        var siteDb = new SiteDatabase(Options.Create(new SiteOptions { DatabasePath = sitePath }), NullLogger<SiteDatabase>.Instance, TimeProvider.System);
        if (siteDb.Snapshot is not { } snapshot) {
            AnsiConsole.MarkupLineInterpolated($"[red]Cannot use the site database[/] {sitePath}: {siteDb.PublicNotReadyReason}. Build it with site build-db.");
            return -1;
        }

        var reports = ReportPathResolver.ResolveDirectory(paths, null, null);
        var report = settings.ReportDirectory ?? Directory.GetDirectories(reports, "taxobox-status-*").Order(StringComparer.Ordinal).LastOrDefault();
        var list = report is null ? null : Path.Combine(report, "edits.csv");
        if (list is null || !File.Exists(list)) {
            AnsiConsole.MarkupLineInterpolated($"[red]No edits.csv found in[/] {report ?? reports}. Run wikipedia plan-taxobox-status first.");
            return -1;
        }
        var candidates = ReadCandidates(list, settings);
        if (candidates.Count == 0) {
            AnsiConsole.MarkupLineInterpolated($"[yellow]No matching articles in[/] {list}");
            return 1;
        }

        var logPath = TaxoboxEditLog.PathFor(reports, snapshot.IucnRelease);
        TaxoboxEditLog? log = null;
        IReadOnlySet<long> edited;
        try {
            log = settings.Apply ? TaxoboxEditLog.Open(logPath) : null;
            edited = log?.EditedTaxa ?? TaxoboxEditLog.ReadEditedTaxa(logPath);
        } catch (IOException ex) {
            AnsiConsole.MarkupLineInterpolated($"[red]Cannot open the edit log, which another run may be using:[/] {ex.Message}");
            return -1;
        }
        using (log) {
            var todo = TaxoboxStatusRunner.Shuffled(candidates.Where(c => !edited.Contains(c.TaxonId))).ToList();
            AnsiConsole.MarkupLineInterpolated($"Articles from {list}: {candidates.Count:N0}. Edited earlier for {snapshot.IucnRelease}: {candidates.Count - todo.Count:N0}.");

            using var client = new WikipediaEditClient(WikipediaConfiguration.FromEnvironment());
            if (settings.Apply && !await LoginAsync(client, cancellationToken).ConfigureAwait(false)) {
                return 1;
            }
            using var statuses = new SiteQueries(siteDb).OpenStatusLookup();
            var planner = new TaxoboxStatusPlanner(statuses, DateOnly.FromDateTime(DateTime.UtcNow), snapshot.IucnRelease);
            var runner = new TaxoboxStatusRunner(client,
                (page, taxonId) => planner.Plan(page.Title, page.RevisionId, page.Text, taxonId),
                plan => IsWanted(settings, plan));

            var counts = new Dictionary<TaxoboxRunResult, int>();
            var stopped = await runner.RunAsync(todo, limit, settings.Apply, delay, row => {
                counts[row.Result] = counts.GetValueOrDefault(row.Result) + 1;
                if (row.Result == TaxoboxRunResult.Saved) {
                    log!.Add(row, DateTime.UtcNow);
                }
                Print(row);
            }, cancellationToken).ConfigureAwait(false);

            int Count(TaxoboxRunResult result) => counts.GetValueOrDefault(result);
            AnsiConsole.WriteLine();
            if (stopped is not null) {
                AnsiConsole.MarkupLineInterpolated($"[yellow]Stopped early:[/] {stopped}.");
            }
            AnsiConsole.MarkupLineInterpolated(settings.Apply
                ? (FormattableString)$"Saved: {Count(TaxoboxRunResult.Saved):N0}. Not edited: {Count(TaxoboxRunResult.NotEdited):N0}. Edit conflicts: {Count(TaxoboxRunResult.Conflict):N0}. Failed: {Count(TaxoboxRunResult.Failed):N0}. Log: {logPath}"
                : $"Nothing was saved. Edits shown: {Count(TaxoboxRunResult.WouldSave):N0}. Not edited: {Count(TaxoboxRunResult.NotEdited):N0}. Add --apply and --limit to save edits.");
            return stopped is not null || Count(TaxoboxRunResult.Failed) > 0 ? 1 : 0;
        }
    }

    // Whether this run makes a ready edit. An edit that keeps the old citation is wanted whatever its form.
    internal static bool IsWanted(Settings settings, TaxoboxEditPlan plan) => settings.Title is not null
        || ((settings.OtherCitations || !plan.CitationChanged || plan.Form == StatusCitationForm.CiteIucn) && (!settings.CategoryChanges || plan.CategoryChanged));

    private static void Print(TaxoboxRunRow row) {
        switch (row.Result) {
            case TaxoboxRunResult.WouldSave:
                AnsiConsole.MarkupLineInterpolated($"\n[green]{row.Candidate.Title}[/] (revision {row.RevisionBefore})");
                AnsiConsole.WriteLine($"Before:\n{row.Plan!.Before}\nAfter:\n{row.Plan.After}\nEdit summary: {row.Plan.EditSummary}");
                break;
            case TaxoboxRunResult.Saved:
                AnsiConsole.MarkupLineInterpolated($"[green]Saved[/] {row.Candidate.Title}: {row.Plan!.EditSummary} (revision {row.RevisionAfter})");
                break;
            case TaxoboxRunResult.NotEdited:
                AnsiConsole.MarkupLineInterpolated($"[grey]Not edited: {row.Candidate.Title}: {row.Detail}[/]");
                break;
            default:
                AnsiConsole.MarkupLineInterpolated($"[red]{(row.Result == TaxoboxRunResult.Conflict ? "Edit conflict" : "Failed")}:[/] {row.Candidate.Title}: {row.Detail}");
                break;
        }
    }

    private static async Task<bool> LoginAsync(WikipediaEditClient client, CancellationToken ct) {
        EnvFileLoader.LoadIfPresent();
        var username = Environment.GetEnvironmentVariable("WIKIPEDIA_BOT_USERNAME")?.Trim();
        var password = Environment.GetEnvironmentVariable("WIKIPEDIA_BOT_PASSWORD")?.Trim();
        if (string.IsNullOrEmpty(username) || string.IsNullOrEmpty(password)) {
            AnsiConsole.MarkupLine("[red]Missing Wikipedia login.[/] Set WIKIPEDIA_BOT_USERNAME and WIKIPEDIA_BOT_PASSWORD in the environment or in .env.");
            AnsiConsole.MarkupLine("[grey]Create a bot password at https://en.wikipedia.org/wiki/Special:BotPasswords with the grants \"High-volume (bot) access\" and \"Edit existing pages\". The username has the form Account@BotName.[/]");
            return false;
        }
        if (await client.LoginAsync(username, password, ct).ConfigureAwait(false) is { } error) {
            AnsiConsole.MarkupLineInterpolated($"[red]Login failed:[/] {error}");
            return false;
        }
        AnsiConsole.MarkupLineInterpolated($"Logged in as [white]{client.LoggedInAs}[/].");
        return true;
    }

    // The report's columns narrow the list, so the run reads fewer articles it will not edit.
    private static List<TaxoboxEditCandidate> ReadCandidates(string path, Settings settings) {
        var title = settings.Title is null ? null : WikipediaTitleHelper.Normalize(settings.Title);
        var candidates = new List<TaxoboxEditCandidate>();
        using var reader = new CsvReader(new StreamReader(path), CultureInfo.InvariantCulture);
        reader.Read();
        reader.ReadHeader();
        while (reader.Read()) {
            var article = reader.GetField("article")!;
            if (title is not null ? WikipediaTitleHelper.Normalize(article) != title
                : (settings.CategoryChanges && reader.GetField("status_now") == reader.GetField("status_new"))
                    || (!settings.OtherCitations && reader.GetField("citation_changes") == "yes" && reader.GetField("citation_form") != nameof(StatusCitationForm.CiteIucn))) {
                continue;
            }
            candidates.Add(new TaxoboxEditCandidate(article, reader.GetField<long>("taxon_id")));
        }
        return candidates;
    }
}
