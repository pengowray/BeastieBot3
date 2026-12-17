using System.ComponentModel;
using BeastieBot3.Configuration;
using BeastieBot3.Infrastructure;
using BeastieBot3.Site;
using BeastieBot3.Site.Data;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Spectre.Console;
using Spectre.Console.Cli;

// `wikipedia plan-taxobox-status`: the dry run of Beastie Bot's taxobox task. For every species
// article in the Wikipedia cache whose taxobox has an IUCN status, it works out the edit that would
// bring the status and its citation up to date (TaxoboxStatusPlanner) and writes the edits, the
// edits left for a person to check, and the skipped articles to a folder (TaxoboxStatusReport).
// It reads only local databases. The bot itself must read each article again and plan its edit from
// that text, because the cached copy can be older than the article.

namespace BeastieBot3.Wikipedia;

[CommandInfo("wikipedia plan-taxobox-status", CommandKind.ReadOnly,
    "Work out the edits that would bring the IUCN status and its citation up to date in the taxoboxes of the species articles in the Wikipedia cache, without editing Wikipedia. Writes a folder with a summary, the edits that are ready, the edits left for people to check, the articles skipped with the reason, and sample edits as wikitext. Refresh the cache first with wikipedia fetch-pages --refresh-only --refresh-days 14 --wikitext-only.",
    Examples = new[] {
        "wikipedia plan-taxobox-status",
        "wikipedia plan-taxobox-status --title \"Blue whale\"",
        "wikipedia plan-taxobox-status --limit 2000",
    })]
internal sealed class WikipediaPlanTaxoboxStatusCommand : Command<WikipediaPlanTaxoboxStatusCommand.Settings> {
    public sealed class Settings : CommonSettings {
        [CommandOption("--cache <FILE>")]
        [Description("Wikipedia cache database. Default: Datastore:enwiki_cache_sqlite in paths.ini.")]
        public string? CachePath { get; init; }

        [CommandOption("--site-db <FILE>")]
        [Description("The public site's database. Default: Datastore:site_sqlite in paths.ini.")]
        public string? SiteDatabase { get; init; }

        [CommandOption("--title <TITLE>")]
        [Description("Check only this article, and print its edit. No files are written.")]
        public string? Title { get; init; }

        [CommandOption("--limit <N>")]
        [Description("Check at most N articles. 0 or unset: no limit.")]
        public int Limit { get; init; }

        [CommandOption("-o|--output <DIR>")]
        [Description("Folder that gets the new report folder. Default: Datastore:reports_dir in paths.ini.")]
        public string? OutputDirectory { get; init; }
    }

    public override int Execute(CommandContext context, Settings settings, CancellationToken cancellationToken) {
        _ = context;
        var paths = settings.CreatePaths();
        string cachePath;
        try {
            cachePath = paths.ResolveWikipediaCachePath(settings.CachePath);
        } catch (InvalidOperationException ex) {
            AnsiConsole.MarkupLineInterpolated($"[red]{ex.Message}[/]");
            return -1;
        }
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
        using var cache = WikipediaCacheStore.OpenReadOnly(cachePath);
        if (cache is null) {
            AnsiConsole.MarkupLineInterpolated($"[red]Wikipedia cache not found:[/] {cachePath}");
            return -1;
        }

        using var statuses = new SiteQueries(siteDb).OpenStatusLookup();
        var planner = new TaxoboxStatusPlanner(statuses, DateOnly.FromDateTime(DateTime.UtcNow), snapshot.IucnRelease);
        var taxa = SiteArticles(sitePath);
        if (settings.Title is { } title) {
            return PlanOne(cache, planner, taxa, title);
        }
        if (settings.Limit > 0 && taxa.Count > settings.Limit) {
            taxa = taxa.Take(settings.Limit).ToList();
        }

        var plans = new List<TaxoboxEditPlan>();
        var planned = new HashSet<long>();
        var notDownloaded = 0;
        var failures = new List<(string Title, string Error)>();
        ProgressConsole.Run("Articles", taxa.Count, progress => {
            foreach (var taxon in taxa) {
                cancellationToken.ThrowIfCancellationRequested();
                progress.Increment(1);
                if (cache.ResolveDownloadedArticle(taxon.Title, readTaxobox: false) is not { } article || cache.ReadPageText(article.PageRowId) is not { } page) {
                    notDownloaded++;
                    continue;
                }
                if (!IsArticleOf(cache, article.PageRowId, taxon.ScientificName) || !planned.Add(article.PageRowId)) {
                    continue;
                }
                try {
                    // The new text is the whole article; keeping 13,000 of them is not needed here.
                    plans.Add(planner.Plan(page.Title, page.RevisionId, page.Wikitext, taxon.TaxonId) with { NewText = null });
                } catch (Exception ex) when (ex is not OperationCanceledException) {
                    failures.Add((page.Title, ex.Message));
                }
            }
        });
        foreach (var (failed, error) in failures) {
            AnsiConsole.MarkupLineInterpolated($"[red]Could not check[/] {failed}: {error}");
        }

        var directory = Path.Combine(ReportPathResolver.ResolveDirectory(paths, settings.OutputDirectory, Path.GetDirectoryName(cachePath)),
            $"taxobox-status-{DateTimeOffset.Now:yyyyMMdd-HHmmss}");
        var report = new TaxoboxStatusReport(plans, snapshot.IucnRelease, snapshot.Get(Shared.SiteData.SiteDbSchema.MetaKeys.BuiltAtUtc) ?? "unknown", notDownloaded);
        foreach (var path in report.Write(directory)) {
            AnsiConsole.MarkupLineInterpolated($"[green]Written:[/] {path}");
        }
        int Count(TaxoboxEditBucket bucket) => plans.Count(p => p.Bucket == bucket);
        AnsiConsole.MarkupLineInterpolated(
            $"Articles checked: {plans.Count:N0}. Ready to edit: [green]{Count(TaxoboxEditBucket.Ready):N0}[/]. Left for people to check: [yellow]{Count(TaxoboxEditBucket.Held):N0}[/]. Out of date but skipped: [yellow]{Count(TaxoboxEditBucket.Skipped):N0}[/]. Up to date: {Count(TaxoboxEditBucket.UpToDate):N0}.");
        return failures.Count > 0 ? 1 : 0;
    }

    private static int PlanOne(WikipediaCacheStore cache, TaxoboxStatusPlanner planner, IReadOnlyList<SiteArticle> taxa, string title) {
        if (cache.ResolveDownloadedArticle(title, readTaxobox: false) is not { } article || cache.ReadPageText(article.PageRowId) is not { } page) {
            AnsiConsole.MarkupLineInterpolated($"[red]Not in the Wikipedia cache:[/] {title}. Download it with wikipedia fetch-pages --title.");
            return -1;
        }
        // The site database can have the article's earlier title, which is now a redirect to it.
        string[] keys = [WikipediaTitleHelper.Normalize(page.Title), WikipediaTitleHelper.Normalize(title)];
        if (taxa.FirstOrDefault(t => keys.Contains(WikipediaTitleHelper.Normalize(t.Title)) && IsArticleOf(cache, article.PageRowId, t.ScientificName)) is not { } taxon) {
            AnsiConsole.MarkupLineInterpolated($"[red]No IUCN taxon has this article:[/] {page.Title}");
            return -1;
        }
        var plan = planner.Plan(page.Title, page.RevisionId, page.Wikitext, taxon.TaxonId);
        AnsiConsole.MarkupLineInterpolated($"{plan.Title}: {plan.Bucket} {string.Join("; ", plan.Reasons.Select(TaxoboxStatusReport.Describe))}");
        if (plan.After is not null) {
            AnsiConsole.WriteLine($"\nBefore:\n{plan.Before}\n\nAfter:\n{plan.After}\n\nEdit summary: {plan.EditSummary}");
        }
        return 0;
    }

    // The taxobox is about the taxon, as site build-db decides for the species page.
    private static bool IsArticleOf(WikipediaCacheStore cache, long pageRowId, string scientificName) =>
        cache.GetTaxoboxFields(pageRowId) is { } fields && SiteBuild.SiteTaxoboxStatusReader.Subject(fields) is { } subject
        && SiteBuild.SiteTaxoboxStatusReader.SameTaxon(subject, scientificName);

    private sealed record SiteArticle(long TaxonId, string ScientificName, string Title);

    // The taxa in the release that have a global assessment and an English Wikipedia article.
    private static List<SiteArticle> SiteArticles(string sitePath) {
        using var connection = new Microsoft.Data.Sqlite.SqliteConnection(new Microsoft.Data.Sqlite.SqliteConnectionStringBuilder {
            DataSource = sitePath, Mode = Microsoft.Data.Sqlite.SqliteOpenMode.ReadOnly,
        }.ToString());
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT taxon_id, scientific_name, enwiki_title FROM taxon WHERE in_release = 1 AND enwiki_title IS NOT NULL AND latest_global_assessment_id IS NOT NULL ORDER BY enwiki_title, taxon_id";
        using var reader = command.ExecuteReader();
        var rows = new List<SiteArticle>();
        while (reader.Read()) {
            rows.Add(new SiteArticle(reader.GetInt64(0), reader.GetString(1), reader.GetString(2)));
        }
        return rows;
    }
}
