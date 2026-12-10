using System;
using System.ComponentModel;
using System.Threading;
using Spectre.Console;
using Spectre.Console.Cli;
using BeastieBot3.Configuration;
using BeastieBot3.Wikidata;

// Copies enwiki sitelinks from WikidataCacheStore to WikipediaCacheStore queue.
// Reads wikidata_sitelinks table (populated when parsing Wikidata entity JSON),
// adds titles to page_queue for WikipediaFetchCommand. Supports --refresh-days
// to re-fetch stale pages. Run via: wikipedia enqueue

namespace BeastieBot3.Wikipedia;

[CommandInfo("wikipedia enqueue-wikidata", CommandKind.Mutates,
    "Add the English Wikipedia sitelink title of each item in the Wikidata cache to the Wikipedia download queue.",
    Reason = "Seeds the Wikipedia cache with titles from Wikidata enwiki sitelinks.",
    Rerun = RerunEffect.IdempotentAdd,
    Examples = new[] {
        "wikipedia enqueue-wikidata",
        "wikipedia enqueue-wikidata --limit 1000"
    })]
public sealed class WikipediaEnqueueCommand : Command<WikipediaEnqueueCommand.Settings> {
    public sealed class Settings : CommonSettings {
        [CommandOption("--cache <FILE>")]
        [Description("Path to the Wikipedia cache SQLite database. Defaults to Datastore:enwiki_cache_sqlite.")]
        public string? CachePath { get; init; }

        [CommandOption("--wikidata-cache <FILE>")]
        [Description("Path to the Wikidata cache SQLite database. Defaults to Datastore:wikidata_cache_sqlite.")]
        public string? WikidataCachePath { get; init; }

        [CommandOption("--limit <N>")]
        [Description("Maximum number of Wikidata items to read from the Wikidata cache (0 = every item, the default). Items without an English Wikipedia sitelink count toward the limit, so fewer titles than the limit may be queued.")]
        public int Limit { get; init; }

        [CommandOption("--resume-after <ID>")]
        [Description("Resume after the specified numeric Wikidata Q-id (e.g. 12345).")]
        public long? ResumeAfter { get; init; }

        [CommandOption("--force-refresh")]
        [Description("Queue sitelink titles that are already in the Wikipedia cache for download again, however recently they were downloaded.")]
        public bool ForceRefresh { get; init; }

        [CommandOption("--refresh-days <DAYS>")]
        [Description("Queue sitelink titles that are already in the Wikipedia cache for download again if their last download or download attempt was more than DAYS days ago (0 = off).")]
        public int? RefreshDays { get; init; }
    }

    public override int Execute(CommandContext context, Settings settings, CancellationToken cancellationToken) {
        var paths = settings.CreatePaths();
        var cachePath = paths.ResolveWikipediaCachePath(settings.CachePath);
        var wikidataPath = paths.ResolveWikidataCachePath(settings.WikidataCachePath);

        using var wikiStore = WikipediaCacheStore.Open(cachePath);
        using var wikidataStore = WikidataCacheStore.Open(wikidataPath);

        var limit = settings.Limit <= 0 ? int.MaxValue : Math.Clamp(settings.Limit, 1, int.MaxValue);
        var seeds = wikidataStore.GetEnwikiSitelinks(settings.ResumeAfter, limit);
        if (seeds.Count == 0) {
            AnsiConsole.MarkupLine("[yellow]No Wikidata sitelinks found within the given range.[/]");
            return 0;
        }

        var now = DateTime.UtcNow;
        var inserted = 0;
        var refreshed = 0;
        var skipped = 0;
        DateTime? refreshThreshold = null;
        if (settings.RefreshDays.HasValue && settings.RefreshDays.Value > 0) {
            refreshThreshold = now.AddDays(-settings.RefreshDays.Value);
        }

        foreach (var seed in seeds) {
            cancellationToken.ThrowIfCancellationRequested();
            var normalized = WikipediaTitleHelper.Normalize(seed.Title);
            if (string.IsNullOrWhiteSpace(normalized)) {
                continue;
            }

            var existing = wikiStore.GetPageByNormalizedTitle(normalized);
            var candidate = new WikiPageCandidate(seed.Title.Trim(), normalized, PageId: null, now, now);
            if (existing is null) {
                wikiStore.UpsertPageCandidate(candidate);
                inserted++;
                continue;
            }

            var needsRefresh = settings.ForceRefresh;
            if (!needsRefresh && refreshThreshold.HasValue) {
                needsRefresh = !existing.LastSeenAt.HasValue || existing.LastSeenAt.Value < refreshThreshold.Value;
            }

            if (!needsRefresh) {
                skipped++;
                continue;
            }

            // Refresh in place: update the existing row and reset it to pending instead of
            // deleting + re-inserting, so taxon matches (page_row_id) aren't orphaned and the
            // cached taxobox/categories survive until the re-fetch overwrites them.
            wikiStore.UpsertPageCandidate(candidate);
            wikiStore.MarkPageForRefresh(existing.PageRowId, now);
            refreshed++;
        }

        var lastNumericId = seeds[^1].EntityNumericId;
        AnsiConsole.MarkupLine($"Processed [green]{seeds.Count}[/] sitelinks (inserted [green]{inserted}[/], refreshed [grey]{refreshed}[/], skipped [grey]{skipped}[/]).");
        AnsiConsole.MarkupLine($"Next resume hint: Q{lastNumericId}.");
        return 0;
    }
}
