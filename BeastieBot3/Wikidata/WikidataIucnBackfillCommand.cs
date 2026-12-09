using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;
using Spectre.Console;
using Spectre.Console.Cli;
using BeastieBot3.Configuration;
using BeastieBot3.Iucn;
using BeastieBot3.Taxonomy;

// Identifies IUCN taxa without Wikidata entities and attempts to find them.
// Uses SPARQL to search for taxa by scientific name when P627 (IUCN ID) is
// missing. Adds discovered Q-IDs to wikidata_items for subsequent download.
// Improves coverage beyond the P627-based seed. Run: wikidata backfill

namespace BeastieBot3.Wikidata;

public sealed class WikidataIucnBackfillSettings : CommonSettings {
    [CommandOption("--iucn-db <PATH>")]
    [Description("Override path to the IUCN taxonomy SQLite database (defaults to Datastore:IUCN_sqlite_from_cvs).")]
    public string? IucnDatabase { get; init; }

    [CommandOption("--iucn-api-cache <PATH>")]
    [Description("Override path to the IUCN API cache SQLite database (defaults to Datastore:IUCN_api_cache_sqlite).")]
    public string? IucnApiCache { get; init; }

    [CommandOption("--col-db <PATH>")]
    [Description("Override path to the Catalogue of Life SQLite database (defaults to Datastore:COL_sqlite).")]
    public string? ColDatabase { get; init; }

    [CommandOption("--wikidata-cache <PATH>")]
    [Description("Override path to the Wikidata cache SQLite database (defaults to Datastore:wikidata_cache_sqlite).")]
    public string? WikidataCache { get; init; }

    [CommandOption("--limit <N>")]
    [Description("Maximum number of taxa to search for on Wikidata (0 = no limit). Taxa that this run links to a cached item by scientific name are not searched for, so they do not count toward the limit.")]
    public int Limit { get; init; }

    [CommandOption("--queue-all-synonyms")]
    [Description("Search Wikidata for the IUCN scientific name and every synonym, even after an item is found. Items not yet cached go into the download queue, but the taxon is linked to only one item: the item found by the scientific name, or if there is none, an item found by a synonym.")]
    public bool QueueAllSynonyms { get; init; }

    [CommandOption("--retry-missing")]
    [Description("Search again for taxa a previous run searched for and did not find. Off by default, so a run after a new release spends its time on taxa never searched.")]
    public bool RetryMissing { get; init; }

    [CommandOption("--retry-missing-after <DAYS>")]
    [Description("Search again only for taxa last searched more than this many days ago. Implies --retry-missing.")]
    public int? RetryMissingAfterDays { get; init; }
}

[CommandInfo("wikidata backfill-iucn", CommandKind.Mutates,
    "Link IUCN taxa to Wikidata items, for taxa not yet linked (by P627 or by an earlier run). If exactly one cached item has the taxon's scientific name, the taxon is linked to that item; otherwise Wikidata is searched for the scientific name, then, if nothing is found, for the taxon's synonyms, and the taxon is linked to the item found. Items not yet cached are added to the download queue. Taxa searched before without a result are skipped unless --retry-missing is set.",
    Reason = "Searches Wikidata for IUCN taxa without cached entities and queues what it finds.",
    Rerun = RerunEffect.Discovers,
    Examples = new[] {
        "wikidata backfill-iucn",
        "wikidata backfill-iucn --limit 500 --queue-all-synonyms",
        "wikidata backfill-iucn --retry-missing-after 180"
    })]
public sealed class WikidataIucnBackfillCommand : AsyncCommand<WikidataIucnBackfillSettings> {
    public override async Task<int> ExecuteAsync(CommandContext context, WikidataIucnBackfillSettings settings, CancellationToken cancellationToken) {
        _ = context;

        if (settings.Limit < 0) {
            AnsiConsole.MarkupLine("[red]--limit must be zero or greater.[/]");
            return -1;
        }

        var paths = settings.CreatePaths();
        string iucnPath;
        string wikidataCachePath;
        try {
            iucnPath = paths.ResolveIucnDatabasePath(settings.IucnDatabase, "--iucn-db");
            wikidataCachePath = paths.ResolveWikidataCachePath(settings.WikidataCache);
        }
        catch (Exception ex) {
            AnsiConsole.MarkupLineInterpolated($"[red]{Markup.Escape(ex.Message)}[/]");
            return -2;
        }

        var colPath = TryResolveOptionalPath(settings.ColDatabase, paths.GetColSqlitePath(), "Catalogue of Life SQLite database");
        var iucnApiCachePath = TryResolveOptionalPath(settings.IucnApiCache, paths.GetIucnApiCachePath(), "IUCN API cache SQLite database");

        if (!File.Exists(iucnPath)) {
            AnsiConsole.MarkupLineInterpolated($"[red]IUCN Red List database not found:[/] {Markup.Escape(iucnPath)}");
            return -3;
        }

        if (!File.Exists(wikidataCachePath)) {
            AnsiConsole.MarkupLineInterpolated($"[red]Wikidata cache SQLite database not found:[/] {Markup.Escape(wikidataCachePath)}");
            return -4;
        }

        if (colPath is not null && !File.Exists(colPath)) {
            AnsiConsole.MarkupLineInterpolated($"[yellow]Catalogue of Life database not found at {Markup.Escape(colPath)}; COL synonyms disabled.[/]");
            colPath = null;
        }

        if (iucnApiCachePath is not null && !File.Exists(iucnApiCachePath)) {
            AnsiConsole.MarkupLineInterpolated($"[yellow]IUCN API cache database not found at {Markup.Escape(iucnApiCachePath)}; API synonyms disabled.[/]");
            iucnApiCachePath = null;
        }

        AnsiConsole.MarkupLine("[grey]Starting Wikidata IUCN backfill...[/]");
        AnsiConsole.MarkupLineInterpolated($"[grey]IUCN DB:[/] {Markup.Escape(iucnPath)}");
        AnsiConsole.MarkupLineInterpolated($"[grey]Wikidata cache:[/] {Markup.Escape(wikidataCachePath)}");
        if (!string.IsNullOrWhiteSpace(iucnApiCachePath)) {
            AnsiConsole.MarkupLineInterpolated($"[grey]IUCN API cache:[/] {Markup.Escape(iucnApiCachePath!)}");
        }
        if (!string.IsNullOrWhiteSpace(colPath)) {
            AnsiConsole.MarkupLineInterpolated($"[grey]COL DB:[/] {Markup.Escape(colPath!)}");
        }

        AnsiConsole.MarkupLine("[grey]Opening databases...[/]");
        using var iucnConnection = OpenReadOnlyConnection(iucnPath);
        using var store = WikidataCacheStore.Open(wikidataCachePath);
        using var wikidataIndexConnection = OpenReadOnlyConnection(wikidataCachePath);
        using var synonymService = new IucnSynonymService(iucnApiCachePath, iucnPath, colPath);
        using var wikidataClient = new WikidataApiClient(WikidataConfiguration.FromEnvironment());

        if (!synonymService.HasIucnSynonyms) {
            AnsiConsole.MarkupLine("[yellow]No IUCN synonyms: found neither the IUCN API cache nor an IUCN CSV export with synonyms (exports from release 2026-2 on). Only local synonyms will be used.[/]");
        }

        if (!synonymService.HasColDatabase) {
            AnsiConsole.MarkupLine("[yellow]COL SQLite database not available; COL synonyms will be skipped.[/]");
        }

        // Taxa a previous run searched for and did not find. Wikidata does not gain an item for
        // most of them between releases, so re-searching the whole tail every run buries the new
        // taxa behind hours of repeat work. They are skipped unless asked for.
        var retryCutoff = settings.RetryMissingAfterDays is { } days && days > 0
            ? DateTime.UtcNow.AddDays(-days)
            : (DateTime?)null;
        var retryMissing = settings.RetryMissing || retryCutoff is not null;
        var previousMisses = retryMissing
            ? (retryCutoff is null ? new HashSet<string>(StringComparer.OrdinalIgnoreCase) : store.LoadBackfillMisses(retryCutoff))
            : store.LoadBackfillMisses();

        var repository = new IucnTaxonomyRepository(iucnConnection);
        var existingTaxonIds = LoadCachedTaxonIds(wikidataIndexConnection);
        var existingNames = LoadScientificNames(wikidataIndexConnection);
        var knownEntities = LoadKnownEntityIds(wikidataIndexConnection);
        var stats = new BackfillStats();
        var newMisses = new List<WikidataBackfillMiss>();
        var nameLinks = new List<WikidataPendingIucnMatchRow>();
        var rowLimit = settings.Limit > 0 ? settings.Limit : int.MaxValue;
        AnsiConsole.MarkupLineInterpolated($"[grey]Loaded {existingTaxonIds.Count:n0} cached IUCN ids, {existingNames.Count:n0} normalized names, {knownEntities.Count:n0} known entities.[/]");
        AnsiConsole.MarkupLineInterpolated($"[grey]Queue all synonyms:[/] {(settings.QueueAllSynonyms ? "yes" : "no")}, limit: {(rowLimit == int.MaxValue ? "all" : rowLimit.ToString())}.");
        if (previousMisses.Count > 0) {
            AnsiConsole.MarkupLineInterpolated($"[grey]Skipping {previousMisses.Count:n0} taxa searched before with no match. Use --retry-missing to search for them again.[/]");
        } else if (retryMissing) {
            AnsiConsole.MarkupLine("[grey]Searching again for taxa previously searched with no match.[/]");
        }

        const int progressInterval = 250;
        var nextProgress = progressInterval;

        // Written as we go, not once at the end. Each entry is a finished verdict — the taxon
        // was searched under every candidate name and nothing came back — so it is safe to bank
        // whenever the run stops. Holding them to the end meant a timeout threw away hours of
        // searching and the next run started on the same taxa, forever.
        void FlushMisses() {
            if (nameLinks.Count > 0) {
                store.UpsertPendingIucnMatches(nameLinks);
                nameLinks.Clear();
            }
            if (newMisses.Count == 0) return;
            store.RecordBackfillMisses(newMisses);
            newMisses.Clear();
        }

        // One row per assessment: a taxon with a regional assessment too comes back twice, and an
        // unmatched one was searched online twice per run.
        var seenTaxa = new HashSet<long>();

        try {
            foreach (var row in repository.ReadRows(0, cancellationToken)) {
                cancellationToken.ThrowIfCancellationRequested();

                if (!seenTaxa.Add(row.TaxonId) || !IsEligible(row)) {
                    continue;
                }

                var sisId = row.TaxonId.ToString(CultureInfo.InvariantCulture);

                if (existingTaxonIds.Contains(sisId)) {
                    continue;
                }

                if (previousMisses.Contains(sisId)) {
                    stats.SkippedPreviousMiss++;
                    continue;
                }

                var primaryName = row.ScientificNameTaxonomy
                    ?? row.ScientificNameAssessments
                    ?? ScientificNameHelper.BuildFromParts(row.GenusName, row.SpeciesName, row.InfraName);
                var normalizedPrimary = ScientificNameHelper.Normalize(primaryName);
                // A cached item already carries this taxon's name, so there is nothing to search for:
                // link the taxon to it. This used to be a bare `continue`, which recorded nothing:
                // the matcher never got the item's enwiki title as a candidate, and 4,628 taxa sat
                // in "never searched for" through every run. A name shared by two cached items
                // falls through to the search, which picks between them the usual way.
                if (!string.IsNullOrEmpty(normalizedPrimary) && existingNames.TryGetValue(normalizedPrimary, out var namedEntity)) {
                    if (namedEntity is { } entityNumericId) {
                        nameLinks.Add(new WikidataPendingIucnMatchRow(
                            sisId, entityNumericId, $"Q{entityNumericId}", primaryName!,
                            "CachedName", false, DateTime.UtcNow, DateTime.UtcNow));
                        existingTaxonIds.Add(sisId);
                        stats.LinkedByName++;
                        if (nameLinks.Count >= 500) FlushMisses();
                        continue;
                    }
                }

                // Checked here rather than after a match: taxa with no match used to skip the check
                // entirely, so --limit 3 could search hundreds of taxa before the third match.
                // The scan carries on past the limit so every name link above is still made:
                // --limit caps online searches, and a link costs none.
                if (stats.Evaluated >= rowLimit) {
                    continue;
                }

                stats.Evaluated++;
                if (stats.Evaluated >= nextProgress) {
                    FlushMisses();
                    AnsiConsole.MarkupLineInterpolated($"[grey]Evaluated {stats.Evaluated:n0} taxa ({stats.Matches:n0} matches, {stats.Queued:n0} queued)...[/]");
                    nextProgress += progressInterval;
                }

                var candidates = synonymService.GetCandidates(row, cancellationToken);
                if (candidates.Count == 0) {
                    stats.Missing++;
                    newMisses.Add(new WikidataBackfillMiss(sisId, DateTime.UtcNow, 0, "no-names-to-search"));
                    continue;
                }

                var matches = await FindMatchesAsync(candidates, settings.QueueAllSynonyms, wikidataClient, cancellationToken).ConfigureAwait(false);
                if (matches.Count == 0) {
                    stats.Missing++;
                    newMisses.Add(new WikidataBackfillMiss(sisId, DateTime.UtcNow, candidates.Count, "no-match"));
                    continue;
                }

                foreach (var match in matches) {
                    stats.RecordMatch(match);
                    AnsiConsole.MarkupLineInterpolated($"[green]Match #{stats.Matches:n0}:[/] SIS {Markup.Escape(sisId)} via {match.Method} ({Markup.Escape(match.Candidate.Name)}) -> {match.Result.EntityId}");

                    // An item already in the cache still gets the taxon link. Skipping it (as this
                    // did) left the taxon unlinked and unrecorded, so every run searched it again.
                    var alreadyKnown = knownEntities.Contains(match.Result.NumericId);
                    if (alreadyKnown) {
                        stats.AlreadyKnown++;
                    } else {
                        store.UpsertSeeds(new[] { new WikidataSeedRow(match.Result.NumericId, match.Result.EntityId, false, false) });
                    }
                    store.UpsertPendingIucnMatches(new[] {
                        new WikidataPendingIucnMatchRow(
                            sisId!,
                            match.Result.NumericId,
                            match.Result.EntityId,
                            match.Candidate.Name,
                            match.Method.ToString(),
                            match.Candidate.IsSynonym,
                            DateTime.UtcNow,
                            DateTime.UtcNow)
                    });
                    if (!alreadyKnown) {
                        knownEntities.Add(match.Result.NumericId);
                        stats.Queued++;
                    }
                }

                existingTaxonIds.Add(sisId);
            }
        } finally {
            FlushMisses();
        }

        RenderSummary(stats, iucnPath, wikidataCachePath, iucnApiCachePath, colPath, settings.QueueAllSynonyms);
        return 0;
    }

    private static SqliteConnection OpenReadOnlyConnection(string path) {
        var builder = new SqliteConnectionStringBuilder {
            DataSource = path,
            Mode = SqliteOpenMode.ReadOnly
        };

        var connection = new SqliteConnection(builder.ConnectionString);
        connection.Open();
        return connection;
    }

    private static string? TryResolveOptionalPath(string? overrideValue, string? configuredValue, string description) {
        string? candidate = null;
        if (!string.IsNullOrWhiteSpace(overrideValue)) {
            candidate = overrideValue;
        }
        else if (!string.IsNullOrWhiteSpace(configuredValue)) {
            candidate = configuredValue;
        }

        if (string.IsNullOrWhiteSpace(candidate)) {
            return null;
        }

        try {
            return Path.GetFullPath(candidate);
        }
        catch (Exception ex) {
            AnsiConsole.MarkupLineInterpolated($"[yellow]{Markup.Escape(description)} path '{Markup.Escape(candidate)}' could not be resolved: {Markup.Escape(ex.Message)}[/]");
            return null;
        }
    }

    private static bool IsEligible(IucnTaxonomyRow row) {
        if (!string.IsNullOrWhiteSpace(row.SubpopulationName)) {
            return false;
        }

        var infraType = row.InfraType?.Trim();
        if (string.IsNullOrWhiteSpace(row.InfraName)) {
            return !LooksPopulation(infraType) && !LooksVariety(infraType);
        }

        if (LooksPopulation(infraType) || LooksVariety(infraType)) {
            return false;
        }

        return string.IsNullOrWhiteSpace(infraType) || LooksSubspecies(infraType);
    }

    private static bool LooksPopulation(string? text) {
        if (string.IsNullOrWhiteSpace(text)) {
            return false;
        }

        var normalized = text.Trim().ToLowerInvariant();
        return normalized.Contains("population", StringComparison.Ordinal)
            || normalized.Contains("subpopulation", StringComparison.Ordinal)
            || normalized.Contains("regional", StringComparison.Ordinal);
    }

    private static bool LooksVariety(string? text) {
        if (string.IsNullOrWhiteSpace(text)) {
            return false;
        }

        var normalized = text.Trim().ToLowerInvariant();
        return normalized.Contains("variety", StringComparison.Ordinal)
            || normalized.Contains("var.", StringComparison.Ordinal)
            || normalized.Contains("form", StringComparison.Ordinal);
    }

    private static bool LooksSubspecies(string? text) {
        if (string.IsNullOrWhiteSpace(text)) {
            return true;
        }

        var normalized = text.Trim().ToLowerInvariant();
        return normalized.Contains("subspecies", StringComparison.Ordinal)
            || normalized.Contains("subsp", StringComparison.Ordinal)
            || normalized.Contains("ssp", StringComparison.Ordinal);
    }

    private static HashSet<string> LoadCachedTaxonIds(SqliteConnection connection) {
        var set = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT value FROM wikidata_p627_values UNION SELECT iucn_taxon_id FROM wikidata_pending_iucn_matches";
        using var reader = command.ExecuteReader();
        while (reader.Read()) {
            var value = reader.IsDBNull(0) ? null : reader.GetString(0);
            if (!string.IsNullOrWhiteSpace(value)) {
                set.Add(value.Trim());
            }
        }

        return set;
    }

    // Normalized taxon name -> the cached entity carrying it, or null when more than one does.
    private static Dictionary<string, long?> LoadScientificNames(SqliteConnection connection) {
        var names = new Dictionary<string, long?>(StringComparer.OrdinalIgnoreCase);
        var (hasIndex, isComplete) = GetTaxonNameIndexStatus(connection);
        if (hasIndex) {
            LoadScientificNamesFromQuery(connection, names, "SELECT entity_numeric_id, normalized_name FROM wikidata_taxon_name_index");
            if (isComplete && names.Count > 0) {
                return names;
            }
        }

        LoadScientificNamesFromQuery(connection, names, "SELECT entity_numeric_id, LOWER(name) FROM wikidata_scientific_names");
        return names;
    }

    private static void LoadScientificNamesFromQuery(SqliteConnection connection, Dictionary<string, long?> target, string sql) {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();
        while (reader.Read()) {
            if (reader.IsDBNull(0) || reader.IsDBNull(1)) {
                continue;
            }
            var name = reader.GetString(1)?.Trim();
            if (string.IsNullOrWhiteSpace(name)) {
                continue;
            }
            var entity = reader.GetInt64(0);
            if (!target.TryGetValue(name, out var existing)) {
                target[name] = entity;
            } else if (existing is not null && existing != entity) {
                target[name] = null;
            }
        }
    }

    private static (bool HasIndex, bool IsComplete) GetTaxonNameIndexStatus(SqliteConnection connection) {
        using var existsCommand = connection.CreateCommand();
        existsCommand.CommandText = "SELECT 1 FROM sqlite_master WHERE type='table' AND name='wikidata_taxon_name_index' LIMIT 1";
        var hasIndex = existsCommand.ExecuteScalar() is not null;
        if (!hasIndex) {
            return (false, false);
        }

        // Compare distinct entities, not raw rows: the index is keyed (entity, normalized_name)
        // and scientific_names is keyed (entity, language), so their row counts aren't comparable.
        var indexCount = GetDistinctEntityCount(connection, "wikidata_taxon_name_index");
        var sourceCount = GetDistinctEntityCount(connection, "wikidata_scientific_names");
        var isComplete = sourceCount == 0 || indexCount >= sourceCount;
        return (true, isComplete);
    }

    private static long GetDistinctEntityCount(SqliteConnection connection, string table) {
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT COUNT(DISTINCT entity_numeric_id) FROM {table}";
        var result = command.ExecuteScalar();
        return Convert.ToInt64(result ?? 0L);
    }

    private static HashSet<long> LoadKnownEntityIds(SqliteConnection connection) {
        var set = new HashSet<long>();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT entity_numeric_id FROM wikidata_entities";
        using var reader = command.ExecuteReader();
        while (reader.Read()) {
            if (!reader.IsDBNull(0)) {
                set.Add(reader.GetInt64(0));
            }
        }

        return set;
    }

    private static async Task<IReadOnlyList<WikidataMatch>> FindMatchesAsync(IReadOnlyList<TaxonNameCandidate> candidates, bool includeAllSynonyms, WikidataApiClient client, CancellationToken cancellationToken) {
        var results = new List<WikidataMatch>();
        var seen = new HashSet<long>();

        var primaries = candidates.Where(c => !c.IsSynonym).ToList();
        var synonyms = candidates.Where(c => c.IsSynonym).ToList();

        foreach (var candidate in primaries) {
            var match = await SearchSingleAsync(candidate, client, cancellationToken).ConfigureAwait(false);
            if (match is null) {
                continue;
            }

            if (seen.Add(match.Result.NumericId)) {
                results.Add(match);
            }

            if (!includeAllSynonyms) {
                break;
            }
        }

        if (results.Count == 0 || includeAllSynonyms) {
            foreach (var candidate in synonyms) {
                var match = await SearchSingleAsync(candidate, client, cancellationToken).ConfigureAwait(false);
                if (match is null) {
                    continue;
                }

                if (seen.Add(match.Result.NumericId)) {
                    results.Add(match);
                    if (!includeAllSynonyms) {
                        break;
                    }
                }
            }
        }

        return results;
    }

    /// <summary>
    /// Searches for a single Wikidata match for the given taxon name candidate, using P225 (taxon name) first, then falling back to label search.
    /// </summary>
    /// <param name="candidate">The taxon name candidate to search for.</param>
    /// <param name="client">The Wikidata API client to use for searching.</param>
    /// <param name="cancellationToken">A cancellation token to cancel the operation.</param>
    /// <returns>A task that represents the asynchronous search operation. The task result contains the matched Wikidata entry or null if no match is found.</returns>
    private static async Task<WikidataMatch?> SearchSingleAsync(TaxonNameCandidate candidate, WikidataApiClient client, CancellationToken cancellationToken) {
        var byP225 = await client.SearchTaxaByP225Async(candidate.Name, cancellationToken).ConfigureAwait(false);
        var direct = byP225.FirstOrDefault();
        if (direct is not null) {
            return new WikidataMatch(candidate, SearchMatchMethod.TaxonName, direct);
        }

        var byLabel = await client.SearchTaxaByLabelAsync(candidate.Name, cancellationToken).ConfigureAwait(false);
        var labelResult = byLabel.FirstOrDefault();
        if (labelResult is not null) {
            return new WikidataMatch(candidate, SearchMatchMethod.Label, labelResult);
        }

        return null;
    }

    private static void RenderSummary(BackfillStats stats, string iucnPath, string wikidataPath, string? apiCache, string? colPath, bool queueAllSynonyms) {
        AnsiConsole.MarkupLineInterpolated($"[grey]IUCN DB:[/] {Markup.Escape(iucnPath)}");
        AnsiConsole.MarkupLineInterpolated($"[grey]Wikidata cache:[/] {Markup.Escape(wikidataPath)}");
        if (!string.IsNullOrWhiteSpace(apiCache)) {
            AnsiConsole.MarkupLineInterpolated($"[grey]IUCN API cache:[/] {Markup.Escape(apiCache!)}");
        }

        if (!string.IsNullOrWhiteSpace(colPath)) {
            AnsiConsole.MarkupLineInterpolated($"[grey]COL DB:[/] {Markup.Escape(colPath!)}");
        }

        AnsiConsole.MarkupLineInterpolated($"[grey]Queue all synonyms:[/] {(queueAllSynonyms ? "yes" : "no")}");
        var table = new Table().Border(TableBorder.Minimal);
        table.AddColumn("Metric");
        table.AddColumn("Value");
        table.AddRow("Eligible taxa", stats.Evaluated.ToString("n0"));
        table.AddRow("Matches", stats.Matches.ToString("n0"));
        table.AddRow("Synonym matches", stats.SynonymMatches.ToString("n0"));
        table.AddRow("Already known", stats.AlreadyKnown.ToString("n0"));
        table.AddRow("Queued", stats.Queued.ToString("n0"));
        table.AddRow("Linked by exact name, no search needed", stats.LinkedByName.ToString("n0"));
        table.AddRow("Searched, not found", stats.Missing.ToString("n0"));
        table.AddRow("Skipped (searched before, not found)", stats.SkippedPreviousMiss.ToString("n0"));
        AnsiConsole.Write(table);
    }

    private sealed class BackfillStats {
        public long Evaluated { get; set; }
        public long Matches { get; private set; }
        public long SynonymMatches { get; private set; }
        public long AlreadyKnown { get; set; }
        public long Queued { get; set; }
        public long Missing { get; set; }
        public long SkippedPreviousMiss { get; set; }
        public long LinkedByName { get; set; }

        public void RecordMatch(WikidataMatch match) {
            Matches++;
            if (match.Candidate.IsSynonym) {
                SynonymMatches++;
            }
        }
    }

    private sealed record WikidataMatch(TaxonNameCandidate Candidate, SearchMatchMethod Method, WikidataSearchResult Result);

    private enum SearchMatchMethod {
        TaxonName,
        Label
    }
}
