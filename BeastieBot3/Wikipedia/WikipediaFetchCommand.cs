using System;
using System.ComponentModel;
using System.Threading;
using System.Threading.Tasks;
using Spectre.Console;
using Spectre.Console.Cli;
using BeastieBot3.Configuration;

// Processes the Wikipedia page_queue: fetches HTML and wikitext via API,
// stores in pages table. Uses WikipediaPageFetcher for download orchestration.
// Parses taxobox templates from wikitext, storing results in taxobox_data.
// Default batch size 25, respects rate limits. Run via: wikipedia fetch

namespace BeastieBot3.Wikipedia;

[CommandInfo("wikipedia fetch-pages", CommandKind.Mutates,
    "Download queued Wikipedia pages (HTML plus wikitext) into the local cache.",
    Reason = "Downloads queued Wikipedia pages into the local cache.",
    Rerun = RerunEffect.IdempotentAdd,
    Examples = new[] {
        "wikipedia fetch-pages",
        "wikipedia fetch-pages --awaited-only --newest-first --limit 2000",
        "wikipedia fetch-pages --failed-only",
        "wikipedia fetch-pages --exists-first --limit 2000",
        "wikipedia fetch-pages --limit 25",
        "wikipedia fetch-pages --refresh-only --refresh-days 365",
        "wikipedia fetch-pages --title \"Ursus maritimus\""
    })]
public sealed class WikipediaFetchCommand : AsyncCommand<WikipediaFetchCommand.Settings> {
    private const int DefaultBatchSize = 25;
    public sealed class Settings : CommonSettings {
        [CommandOption("--cache <FILE>")]
        [Description("Path to the Wikipedia cache SQLite database. Defaults to Datastore:enwiki_cache_sqlite.")]
        public string? CachePath { get; init; }

        [CommandOption("--limit <N>")]
        [Description("Maximum number of pages to fetch (0 = all pending).")]
        public int Limit { get; init; }

        [CommandOption("--refresh-days <DAYS>")]
        [Description("Re-download cached pages older than the specified number of days.")]
        public int? RefreshDays { get; init; }

        [CommandOption("--title <TITLE>")]
        [Description("Explicit Wikipedia titles to fetch immediately (can be specified multiple times).")]
        public string[] Titles { get; init; } = Array.Empty<string>();

        [CommandOption("--awaited-only")]
        [Description("Download only the queued titles that `wikipedia match-taxa` tried as candidate titles for IUCN taxa that are waiting on a page download. Other queued titles, such as higher-taxon names, are skipped and stay in the queue.")]
        public bool AwaitedOnly { get; init; }

        [CommandOption("--newest-first")]
        [Description("Work through the newest queued titles first (a new release's taxa) instead of the oldest.")]
        public bool NewestFirst { get; init; }

        [CommandOption("--refresh-only")]
        [Description("Re-download cached pages only, ignoring everything never fetched. Needs --refresh-days.")]
        public bool RefreshOnly { get; init; }

        [CommandOption("--exists-first")]
        [Description("Download order: queued titles in the all-titles dump, then queued titles missing from the dump (almost certainly redlinks). If no dump has been imported with `wikipedia titles-dump`, a warning is printed and the usual order is used.")]
        public bool ExistsFirst { get; init; }

        [CommandOption("--failed-only")]
        [Description("Only retry titles whose last download attempt failed. Without this option, a run tries those titles after every title not yet downloaded.")]
        public bool FailedOnly { get; init; }
    }

    public override async Task<int> ExecuteAsync(CommandContext context, Settings settings, CancellationToken cancellationToken) {
        var baseDir = settings.SettingsDir ?? AppContext.BaseDirectory;
        var iniFile = settings.IniFile ?? "paths.ini";
        var paths = new PathsService(iniFile, baseDir);
        var cachePath = paths.ResolveWikipediaCachePath(settings.CachePath);

        using var cacheStore = WikipediaCacheStore.Open(cachePath);
        var workItems = new System.Collections.Generic.List<WikiPageWorkItem>();
        var now = DateTime.UtcNow;
        foreach (var rawTitle in settings.Titles) {
            var normalized = WikipediaTitleHelper.Normalize(rawTitle);
            if (string.IsNullOrWhiteSpace(normalized)) {
                continue;
            }

            var candidate = new WikiPageCandidate(rawTitle.Trim(), normalized, PageId: null, now, now);
            var upsert = cacheStore.UpsertPageCandidate(candidate);
            workItems.Add(new WikiPageWorkItem(upsert.PageRowId, candidate.Title, candidate.NormalizedTitle, WikiPageDownloadStatus.Pending, null, 0));
        }

        DateTime? refreshThreshold = null;
        if (settings.RefreshDays.HasValue && settings.RefreshDays.Value > 0) {
            refreshThreshold = DateTime.UtcNow.AddDays(-settings.RefreshDays.Value);
        }

        if (settings.RefreshOnly && settings.FailedOnly) {
            AnsiConsole.MarkupLine("[red]--refresh-only and --failed-only ask for different pages. Use one or the other.[/]");
            return -1;
        }

        if (settings.RefreshOnly && refreshThreshold is null) {
            AnsiConsole.MarkupLine("[red]--refresh-only needs --refresh-days to say how old a cached page has to be.[/]");
            return -1;
        }

        var existsFirst = settings.ExistsFirst;
        if (existsFirst && cacheStore.CountDumpTitles() == 0) {
            AnsiConsole.MarkupLine("[yellow]--exists-first has nothing to go on: no all-titles dump is imported. Run `wikipedia titles-dump` first. Fetching in the usual order.[/]");
            existsFirst = false;
        }

        var scope = new WikipediaCacheStore.WikiFetchScope {
            RefreshThreshold = refreshThreshold,
            AwaitedOnly = settings.AwaitedOnly,
            RefreshOnly = settings.RefreshOnly,
            FailedOnly = settings.FailedOnly,
            NewestFirst = settings.NewestFirst,
            KnownTitlesFirst = existsFirst,
            FailedBefore = now,   // each failure gets one try per run
        };

        if (existsFirst) {
            var (inDump, absent) = cacheStore.CountQueuedAgainstDump();
            AnsiConsole.MarkupLineInterpolated(
                $"[grey]Dump check:[/] {inDump:n0} queued titles are in the all-titles dump; {absent:n0} are not (likely redlinks) and go last.");
        }

        // The queue holds six figures of titles, so say up front how many this run's scope
        // covers -- otherwise "--limit 500" gives no sense of what fraction is left.
        if (settings.Titles.Length == 0) {
            var queued = cacheStore.CountPendingPages(scope);
            var everything = cacheStore.CountPendingPages(new WikipediaCacheStore.WikiFetchScope { RefreshThreshold = refreshThreshold });
            if (queued == everything) {
                AnsiConsole.MarkupLineInterpolated($"[grey]Queue:[/] {queued:n0} pages to fetch.");
            } else {
                AnsiConsole.MarkupLineInterpolated($"[grey]Queue:[/] {queued:n0} pages in scope, of {everything:n0} queued in total.");
            }
        }

        var totalLimit = settings.Limit > 0 ? settings.Limit : int.MaxValue;
        var processed = 0;

        var configuration = WikipediaConfiguration.FromEnvironment();
        using var client = new WikipediaApiClient(configuration);
        var fetcher = new WikipediaPageFetcher(cacheStore, client);

        var success = 0;
        var missing = 0;
        var failed = 0;
        var skipped = 0;

        while (processed < totalLimit) {
            cancellationToken.ThrowIfCancellationRequested();

            if (workItems.Count == 0) {
                // Explicit titles are the whole job. Without this, "--title X" went on to work
                // through the entire queue once X was done.
                if (settings.Titles.Length > 0) {
                    break;
                }

                var needed = Math.Min(DefaultBatchSize, totalLimit - processed);
                if (needed <= 0) {
                    break;
                }

                var pending = cacheStore.GetPendingPages(needed, scope);
                if (pending.Count == 0) {
                    break;
                }

                workItems.AddRange(pending);
            }

            var item = workItems[0];
            workItems.RemoveAt(0);

            // Escape the dynamic title/message: a scientific name or synonym can contain
            // '[' (e.g. "[junior synonym]"), which MarkupLine would otherwise parse as a
            // style tag and throw "Could not find color or style ...", aborting the fetch.
            AnsiConsole.MarkupLine($"[grey]Fetching[/] {Markup.Escape(item.PageTitle)}...");
            var outcome = await fetcher.FetchAsync(item, cancellationToken).ConfigureAwait(false);
            processed++;

            if (outcome.Success) {
                success++;
                AnsiConsole.MarkupLine($"[green]✓[/] {Markup.Escape(outcome.FinalTitle ?? outcome.RequestedTitle)}");
            }
            else if (outcome.Missing) {
                missing++;
                AnsiConsole.MarkupLine($"[yellow]![/] Missing {Markup.Escape(outcome.RequestedTitle)} ({Markup.Escape(outcome.Message ?? "not found")})");
            }
            else if (outcome.Skipped) {
                skipped++;
                AnsiConsole.MarkupLine($"[grey]-[/] Skipped {Markup.Escape(outcome.RequestedTitle)} ({Markup.Escape(outcome.Message ?? "duplicate")})");
            }
            else {
                failed++;
                AnsiConsole.MarkupLine($"[red]x[/] Failed {Markup.Escape(outcome.RequestedTitle)}: {Markup.Escape(outcome.Message ?? "(error)")}");
            }
        }

        if (processed == 0) {
            AnsiConsole.MarkupLine("[yellow]No wikipedia pages are pending for download.[/]");
            return 0;
        }

        AnsiConsole.MarkupLine($"Completed fetches. Success: [green]{success}[/], Missing: [yellow]{missing}[/], Skipped: [grey]{skipped}[/], Failed: [red]{failed}[/].");
        return failed > 0 ? 1 : 0;
    }
}
