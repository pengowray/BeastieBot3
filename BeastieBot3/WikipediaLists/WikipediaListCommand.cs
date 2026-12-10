using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using Spectre.Console;
using Spectre.Console.Cli;
using BeastieBot3.CommonNames;
using BeastieBot3.Configuration;
using System.Threading;
using BeastieBot3.Col;
using BeastieBot3.Infrastructure;
using BeastieBot3.Iucn;
using BeastieBot3.Taxonomy;

namespace BeastieBot3.WikipediaLists;

/// <summary>
/// CLI command for Wikipedia list generation. Loads list definitions from YAML,
/// generates wikitext files, writes a generation report + JSON metrics, and
/// optionally compares against a previous run via <c>--compare</c>.
/// </summary>
[CommandInfo("wikipedia generate-lists", CommandKind.ReadOnly,
    "Generate wikitext for IUCN conservation status lists using YAML definitions and mustache templates.",
    Reason = "Generates wikitext list output files only.",
    Examples = new[] {
        "wikipedia generate-lists",
        "wikipedia generate-lists --list amphibians-cr",
        "wikipedia generate-lists --status cr",
        "wikipedia generate-lists --taxa-group mammals --status cr"
    })]
public sealed class WikipediaListCommand : Command<WikipediaListCommand.Settings> {
    public sealed class Settings : CommonSettings {
        [CommandOption("--database <PATH>")]
        public string? DatabasePath { get; init; }

        [CommandOption("--dataset <SOURCE>")]
        [System.ComponentModel.Description("Which IUCN dataset to read: 'csv' (default, the imported CSV release) or 'api' (the CSV-shaped projection of the API cache built by 'iucn api project-view').")]
        public string? Dataset { get; init; }

        [CommandOption("--config <FILE>")]
        public string? ConfigPath { get; init; }

        [CommandOption("--templates <DIR>")]
        public string? TemplatesDirectory { get; init; }

        [CommandOption("--output-dir <DIR>")]
        public string? OutputDirectory { get; init; }

        [CommandOption("--rules <FILE>")]
        public string? RulesPath { get; init; }

        [CommandOption("--list <ID>")]
        [System.ComponentModel.Description("Filter to specific list IDs (repeatable). Use 'wikipedia show-lists' to see available IDs.")]
        public string[]? ListIds { get; init; }

        [CommandOption("--status <CODE>")]
        [System.ComponentModel.Description("Filter to lists whose preset (threat-status grouping) matches, e.g. cr, ex, threatened (repeatable). Handy for testing one status across all taxa.")]
        public string[]? Statuses { get; init; }

        [CommandOption("--taxa-group <NAME>")]
        [System.ComponentModel.Description("Filter to lists whose taxa group matches, e.g. mammals, birds, marine-mammals (repeatable). Combine with --status to narrow further.")]
        public string[]? TaxaGroups { get; init; }

        [CommandOption("--limit <N>")]
        public int? Limit { get; init; }

        [CommandOption("--use-legacy-names")]
        [System.ComponentModel.Description("Skip the Common names store. Use the first English P1843 common name in the Wikidata cache, or the first English common name in the IUCN API cache if Wikidata has none. That name is used even if another taxon has the same common name. The Catalogue of Life database is also ignored, as with --no-col-enrichment.")]
        public bool UseLegacyNames { get; init; }

        [CommandOption("--common-names-db <PATH>")]
        [System.ComponentModel.Description("Path to the Common names store (default: Datastore:common_names_sqlite in paths.ini, or common_names.sqlite in Datastore:datastore_dir when common_names_sqlite is not set). When two or more taxa of the same kingdom in the store have the same common name, the list uses the name for at most one of those taxa: the taxon that has the name from the highest-priority source. Each other taxon with the name is shown with its next common name, or with only its scientific name when it has no other usable common name. A common name set for a taxon in rules/rules-list.txt is used even if another taxon has the same name. 'common-names report --report ambiguous' lists these shared names and shows which taxon each name is used for.")]
        public string? CommonNamesDbPath { get; init; }

        [CommandOption("--col-database <PATH>")]
        [System.ComponentModel.Description("Path to the Catalogue of Life database (default: COL_sqlite in paths.ini). With this database, lists can have section headings at ranks IUCN does not record, such as suborder and tribe, and show the Catalogue of Life spelling in place of IUCN species names with encoding, diacritic, punctuation or spacing errors.")]
        public string? ColDatabasePath { get; init; }

        [CommandOption("--no-col-enrichment")]
        [System.ComponentModel.Description("Ignore the Catalogue of Life database even if the file exists; section headings then use only the ranks in the IUCN data (kingdom, phylum, class, order, family and genus), and species names keep the IUCN spelling even where it has an error.")]
        public bool NoColEnrichment { get; init; }

        [CommandOption("--compare <FILE>")]
        [System.ComponentModel.Description("Compare against a previous structure-metrics.json file for A/B testing.")]
        public string? CompareFile { get; init; }
    }

    public override int Execute(CommandContext context, Settings settings, System.Threading.CancellationToken cancellationToken) {
        var paths = settings.CreatePaths();
        var configPath = ResolveConfigPath(paths, settings.ConfigPath);
        var templatesDir = ResolveTemplatesDir(paths, settings.TemplatesDirectory);
        var rulesPath = ResolveRulesPath(paths, settings.RulesPath);
        var outputDir = ResolveOutputDir(paths, settings.OutputDirectory);
        var databasePath = IucnDatasetResolver.Resolve(paths, settings.Dataset, settings.DatabasePath, "--database");

        var loader = new WikipediaListDefinitionLoader();
        var config = loader.Load(configPath);
        var definitions = FilterDefinitions(config.Lists, settings.ListIds, settings.Statuses, settings.TaxaGroups);
        if (definitions.Count == 0) {
            var activeFilters = DescribeFilters(settings);
            if (activeFilters is not null) {
                AnsiConsole.MarkupLine($"[yellow]No lists matched[/] {activeFilters}.");
            } else {
                AnsiConsole.MarkupLine("[yellow]No lists found in the configuration.[/]");
            }
            AnsiConsole.MarkupLine("[grey]Run[/] [white]wikipedia show-lists[/] [grey]to see all available list IDs, taxa groups and statuses.[/]");
            return 0;
        }

        var summary = DescribeFilters(settings);
        if (summary is not null) {
            AnsiConsole.MarkupLine($"[grey]Filtered to[/] [cyan]{definitions.Count}[/] [grey]list(s) by[/] {summary}.");
        }

        // Orders and families for taxa that IUCN marks "NOT ASSIGNED". Applied to every IUCN query
        // below and to the CoL placement. With --rules they come from that folder; otherwise from the
        // editable rules folder, which col build-placement and the workflow light also read, so all
        // three agree on whether the placement is current.
        IucnNotAssignedRules notAssigned;
        try {
            notAssigned = settings.RulesPath is null
                ? IucnNotAssignedRules.LoadForPaths(paths)
                : IucnNotAssignedRules.LoadFromRulesDir(Path.GetDirectoryName(rulesPath));
        } catch (InvalidOperationException ex) {
            AnsiConsole.MarkupLine($"[red]Could not read {IucnNotAssignedRules.FileName}:[/] {Markup.Escape(ex.Message)}");
            return -1;
        }

        using var query = new IucnListQueryService(databasePath, notAssigned);
        // Read-only per-child status aggregator for parent (nested) lists. Shares the same IUCN DB.
        using var chartData = new IucnChartDataBuilder(databasePath, notAssigned);
        var templates = new WikipediaTemplateRenderer(templatesDir);
        var rules = new Legacy.LegacyTaxaRuleList(rulesPath);

        // Load YAML-based taxon rules (optional)
        var taxonRulesPath = ResolveTaxonRulesPath(paths, rulesPath);
        TaxonRulesService? taxonRules = taxonRulesPath != null ? TaxonRulesService.Load(taxonRulesPath) : null;

        // Decide the common-name source first: the Catalogue of Life placement and name fixes are only
        // wired into the store-backed generator, so they depend on that choice.
        string? commonNamesDbPath = null;
        string? storeNotConfiguredMessage = null;
        if (!settings.UseLegacyNames) {
            try {
                commonNamesDbPath = paths.ResolveCommonNameStorePath(settings.CommonNamesDbPath, "--common-names-db");
            } catch (InvalidOperationException ex) {
                storeNotConfiguredMessage = ex.Message;
            }
        }
        var colDbPath = settings.ColDatabasePath ?? paths.GetColSqlitePath();
        var plan = PlanNameSources(
            settings.UseLegacyNames,
            commonNamesDbPath,
            commonNamesDbPath is not null && File.Exists(commonNamesDbPath),
            settings.NoColEnrichment,
            colDbPath,
            !string.IsNullOrWhiteSpace(colDbPath) && File.Exists(colDbPath));

        ITaxonPlacement? placement = null;
        IDisposable? placementToDispose = null;
        Col.ColNameResolver? colNameResolver = null;
        WikipediaListGenerator generator;
        IDisposable? providerToDispose = null;

        try {
            if (plan.UseStore) {
                AnsiConsole.MarkupLine($"[grey]Using aggregated common names from:[/] {Markup.Escape(commonNamesDbPath!)}");
                var wikipediaCachePath = paths.GetWikipediaCachePath();
                var storeProvider = new StoreBackedCommonNameProvider(commonNamesDbPath!, wikipediaCachePath);
                providerToDispose = storeProvider;
                if (AmbiguousNamesLine(storeProvider.AmbiguousNameCount) is { } ambiguousLine) {
                    AnsiConsole.MarkupLine($"[grey]{Markup.Escape(ambiguousLine)}[/]");
                }
                if (!string.IsNullOrWhiteSpace(wikipediaCachePath) && File.Exists(wikipediaCachePath)) {
                    AnsiConsole.MarkupLine($"[grey]Using Wikipedia cache from:[/] {Markup.Escape(wikipediaCachePath)}");
                }
                if (plan.Col == ColEnrichment.On) {
                    AnsiConsole.MarkupLine($"[grey]Using Catalogue of Life database:[/] {Markup.Escape(colDbPath!)}");
                    // Cleans formatting-equivalent slips in the displayed scientific name.
                    colNameResolver = new Col.ColNameResolver(colDbPath!);
                    (placement, placementToDispose) = LoadPlacement(databasePath, colDbPath!, notAssigned);
                    if (placement is null) {
                        AnsiConsole.MarkupLine($"[yellow]{IucnRanksOnlyNote}[/]");
                    }
                }
                generator = new WikipediaListGenerator(query, templates, rules, storeProvider, placement, taxonRules, chartData, colNameResolver);
            } else {
                var wikidataCachePath = paths.GetWikidataCachePath();
                var iucnApiCachePath = paths.GetIucnApiCachePath();
                var iucnCsvPath = paths.GetIucnDatabasePath();
                ReportLegacyNameSource(plan, commonNamesDbPath, storeNotConfiguredMessage, wikidataCachePath, iucnApiCachePath, iucnCsvPath);
                var legacyProvider = new CommonNameProvider(wikidataCachePath, iucnApiCachePath, iucnCsvPath);
                providerToDispose = legacyProvider;
                generator = new WikipediaListGenerator(query, templates, rules, legacyProvider, taxonRules, chartData);
            }
            if (plan.Col == ColEnrichment.NotFound) {
                AnsiConsole.MarkupLine($"[yellow]Catalogue of Life database not found:[/] {Markup.Escape(colDbPath!)}");
                AnsiConsole.MarkupLine($"[yellow]{IucnOnlyNamesNote}[/]");
            }

            var results = new List<(WikipediaListDefinition Definition, WikipediaListResult Result)>();
            foreach (var definition in definitions) {
                AnsiConsole.MarkupLine($"[grey]Generating[/] [white]{definition.Title}[/]...");
                ChildLinkReport.PrintForList(definition.Id, config.ChildLinkNotes);
                var result = generator.Generate(definition, config.Defaults, outputDir, settings.Limit);
                results.Add((definition, result));
                var problemFlag = result.Metrics?.Problems.Count > 0 ? $" [yellow]({result.Metrics.Problems.Count} problems)[/]" : "";
                AnsiConsole.MarkupLine($"  [green]saved[/] {result.OutputPath} ([cyan]{result.TotalEntries}[/] taxa, [cyan]{result.HeadingCount}[/] headings, dataset {result.DatasetVersion}).{problemFlag}");
            }

            // Write reports
            WriteReport(outputDir, results);
            WriteMetricsJson(outputDir, results);

            // Show problems summary
            ShowProblemsSummary(results);

            // Comparison mode
            if (!string.IsNullOrWhiteSpace(settings.CompareFile)) {
                RunComparison(settings.CompareFile, results);
            }

            return 0;
        }
        finally {
            providerToDispose?.Dispose();
            placementToDispose?.Dispose();
            colNameResolver?.Dispose();
        }
    }

    /// <summary>
    /// The Catalogue of Life nodes between IUCN ranks (suborders, subfamilies) for this IUCN release
    /// and CoL database, and anything to dispose after generation. Section headings use only IUCN
    /// ranks when this returns no placement.
    /// </summary>
    private static (ITaxonPlacement? Placement, IDisposable? ToDispose) LoadPlacement(
        string iucnDbPath, string colDbPath, IucnNotAssignedRules notAssigned) {
        try {
            var status = TaxonPlacementBuild.Status(iucnDbPath, colDbPath, notAssigned: notAssigned);
            if (status.IsCurrent) {
                return (TaxonPlacementStore.LoadOrBuild(iucnDbPath, colDbPath, force: false, progress: null, CancellationToken.None, notAssigned), null);
            }
            AnsiConsole.MarkupLine($"[grey]Building the Catalogue of Life placement before generating the lists: {Markup.Escape(RebuildReason(status))}.[/]");
            TaxonPlacementIndex index = TaxonPlacementIndex.Empty;
            ProgressConsole.Run("Reading IUCN species", 0, handle => {
                index = TaxonPlacementStore.LoadOrBuild(iucnDbPath, colDbPath, force: false,
                    new ColBuildPlacementCommand.ProgressAdapter(handle), CancellationToken.None, notAssigned);
            });
            return (index, null);
        } catch (Exception ex) when (ex is InvalidOperationException or Microsoft.Data.Sqlite.SqliteException or IOException) {
            AnsiConsole.MarkupLine($"[yellow]Could not load the Catalogue of Life placement:[/] {Markup.Escape(ex.Message)}");
            return (null, null);
        }
    }

    private static string RebuildReason(TaxonPlacementStatus status) {
        var built = status.Source?.BuiltAtUtc.ToLocalTime().ToString("d MMM yyyy HH:mm", System.Globalization.CultureInfo.InvariantCulture);
        return status.State switch {
            PlacementState.IucnChanged => $"the IUCN database changed after the placement was last built on {built}",
            PlacementState.ColChanged => $"the Catalogue of Life database changed after the placement was last built on {built}",
            PlacementState.NotAssignedRulesChanged => $"{IucnNotAssignedRules.FileName} changed after the placement was last built on {built}",
            PlacementState.RulesChanged or PlacementState.ThresholdsChanged =>
                $"the saved placement was built on {built} by an older version of BeastieBot3",
            PlacementState.Unreadable => $"the placement file could not be read ({status.Error})",
            _ => "there is none for this IUCN database yet",
        };
    }

    /// <summary>Why the Common names store is not used.</summary>
    internal enum StoreFallback {
        None,
        LegacyRequested,
        NotConfigured,
        NotFound,
    }

    /// <summary>Whether Catalogue of Life enrichment is used, and if not, why.</summary>
    internal enum ColEnrichment {
        On,
        Disabled,
        NotConfigured,
        NotFound,
        NeedsStore,
    }

    internal readonly record struct NameSourcePlan(bool UseStore, StoreFallback StoreFallback, ColEnrichment Col);

    /// <summary>
    /// Chooses the common-name source and whether the Catalogue of Life database is used. Only the
    /// store-backed generator takes the CoL placement and name resolver, so CoL is used only when
    /// the Common names store is. The CoL checks run in the order a user would fix them: an explicit
    /// --no-col-enrichment or --use-legacy-names (whose help says the CoL database is ignored,
    /// so a missing CoL file is not worth a warning), then a missing path or file, then the
    /// missing store.
    /// </summary>
    internal static NameSourcePlan PlanNameSources(
        bool useLegacyNames,
        string? storePath,
        bool storeExists,
        bool noColEnrichment,
        string? colPath,
        bool colExists) {
        var fallback = useLegacyNames ? StoreFallback.LegacyRequested
            : string.IsNullOrWhiteSpace(storePath) ? StoreFallback.NotConfigured
            : !storeExists ? StoreFallback.NotFound
            : StoreFallback.None;
        var useStore = fallback == StoreFallback.None;

        var col = noColEnrichment || useLegacyNames ? ColEnrichment.Disabled
            : string.IsNullOrWhiteSpace(colPath) ? ColEnrichment.NotConfigured
            : !colExists ? ColEnrichment.NotFound
            : !useStore ? ColEnrichment.NeedsStore
            : ColEnrichment.On;

        return new NameSourcePlan(useStore, fallback, col);
    }

    /// <summary>
    /// The line printed under the store path: how many ambiguous common names the whole store has,
    /// which the lists skip (not how many this run's lists leave out).
    /// The names are worked out from the store's common names on each run
    /// (CommonNameStore.QueryAmbiguousNames), so nothing has to be rebuilt first. Null when no
    /// name is skipped.
    /// </summary>
    internal static string? AmbiguousNamesLine(int skipped) => skipped > 0
        ? $"The Common names store has {skipped:N0} ambiguous common names, each shared by two or more taxa of the same kingdom. The lists show each of these names for at most one taxon of that kingdom: the taxon that has the name from the highest-priority source. To see which taxon each name is shown for, run common-names report --report ambiguous."
        : null;

    private const string IucnOnlyNamesNote = "Section headings use only the ranks in the IUCN data (kingdom, phylum, class, order, family and genus), and species names keep the IUCN spelling even where it has an error.";

    private const string IucnRanksOnlyNote = "Section headings in this run use only IUCN's ranks (kingdom, phylum, class, order, family and genus).";

    /// <summary>
    /// Prints why the Common names store is not used, which caches the common names come from
    /// instead, and that Catalogue of Life enrichment is off when that is the reason it is off.
    /// With --use-legacy-names the plan's CoL state is Disabled, so no line about CoL is printed.
    /// </summary>
    private static void ReportLegacyNameSource(
        NameSourcePlan plan,
        string? storePath,
        string? storeNotConfiguredMessage,
        string? wikidataCachePath,
        string? iucnApiCachePath,
        string? iucnCsvPath) {
        switch (plan.StoreFallback) {
            case StoreFallback.NotFound:
                AnsiConsole.MarkupLine($"[yellow]Common names store not found:[/] {Markup.Escape(storePath ?? "")}");
                AnsiConsole.MarkupLine("[yellow]To create the Common names store, run common-names init --aggregate. To use a store at another path, pass --common-names-db <PATH>.[/]");
                break;
            case StoreFallback.NotConfigured:
                AnsiConsole.MarkupLine($"[yellow]{Markup.Escape(storeNotConfiguredMessage ?? "Common names store path is not configured.")}[/]");
                break;
        }

        var wikidataFound = !string.IsNullOrWhiteSpace(wikidataCachePath) && File.Exists(wikidataCachePath);
        var iucnApiFound = !string.IsNullOrWhiteSpace(iucnApiCachePath) && File.Exists(iucnApiCachePath);
        var iucnCsvFound = !string.IsNullOrWhiteSpace(iucnCsvPath) && File.Exists(iucnCsvPath);
        if (wikidataFound) {
            AnsiConsole.MarkupLine($"[grey]Using English common names (P1843) from the Wikidata cache:[/] {Markup.Escape(wikidataCachePath!)}");
        }
        if (iucnApiFound) {
            var label = wikidataFound
                ? "Using English common names from the IUCN API cache where Wikidata has none:"
                : "Using English common names from the IUCN API cache:";
            AnsiConsole.MarkupLine($"[grey]{label}[/] {Markup.Escape(iucnApiCachePath!)}");
        }
        if (iucnCsvFound && CsvHasNameTables(iucnCsvPath!)) {
            AnsiConsole.MarkupLine($"[grey]Using English common names from the IUCN CSV export for taxa the IUCN API cache has no record for:[/] {Markup.Escape(iucnCsvPath!)}");
        }
        if (!wikidataFound && !iucnApiFound && !iucnCsvFound) {
            AnsiConsole.MarkupLine("[yellow]No common names available: the Wikidata cache, the IUCN API cache and the IUCN CSV database were not found.[/]");
        }

        if (plan.Col == ColEnrichment.NeedsStore) {
            AnsiConsole.MarkupLine($"[yellow]Catalogue of Life enrichment is off because it requires the Common names store. {IucnOnlyNamesNote}[/]");
        }
    }

    /// <summary>
    /// Writes a timestamped text report with two tables (by generation order and by size)
    /// plus a problems section listing any structural issues detected in the generated lists.
    /// </summary>
    private static void WriteReport(string outputDir, List<(WikipediaListDefinition Definition, WikipediaListResult Result)> results) {
        if (results.Count == 0) {
            return;
        }

        var now = DateTimeOffset.UtcNow;
        var timestamp = now.ToString("yyyyMMdd-HHmmss", System.Globalization.CultureInfo.InvariantCulture);
        var reportPath = Path.Combine(outputDir, $"generation-report-{timestamp}.txt");
        var datasetVersion = results[0].Result.DatasetVersion;
        var generatedAt = now.ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture);

        using var writer = new StreamWriter(reportPath);
        writer.WriteLine($"Wikipedia List Generation Report");
        writer.WriteLine($"================================");
        writer.WriteLine($"Generated: {generatedAt} UTC");
        writer.WriteLine($"Dataset: {datasetVersion}");
        writer.WriteLine($"Lists: {results.Count}");
        writer.WriteLine();

        // Section 1: By generation order
        writer.WriteLine("BY GENERATION ORDER");
        writer.WriteLine("-------------------");
        writer.WriteLine();
        WriteReportTable(writer, results);

        // Section 2: Sorted by taxa desc, then headings desc
        writer.WriteLine();
        writer.WriteLine("BY SIZE (LARGEST FIRST)");
        writer.WriteLine("-----------------------");
        writer.WriteLine();
        var sorted = results
            .OrderByDescending(r => r.Result.TotalEntries)
            .ThenByDescending(r => r.Result.HeadingCount)
            .ToList();
        WriteReportTable(writer, sorted);

        // Section 3: Problems
        var problemLists = results
            .Where(r => r.Result.Metrics?.Problems.Count > 0)
            .OrderByDescending(r => r.Result.Metrics!.Problems.Count)
            .ToList();
        if (problemLists.Count > 0) {
            writer.WriteLine();
            writer.WriteLine("PROBLEMS DETECTED");
            writer.WriteLine("-----------------");
            writer.WriteLine();
            foreach (var (definition, result) in problemLists) {
                var fileName = Path.GetFileName(result.OutputPath);
                writer.WriteLine($"{fileName}:");
                foreach (var problem in result.Metrics!.Problems) {
                    writer.WriteLine($"  - {problem}");
                }
                writer.WriteLine();
            }
        }

        AnsiConsole.MarkupLine($"[grey]Report saved to[/] {reportPath}");
    }

    private static void WriteReportTable(StreamWriter writer, List<(WikipediaListDefinition Definition, WikipediaListResult Result)> results) {
        writer.WriteLine($"{"File",-55} {"Taxa",7} {"Hdgs",6} {"Ratio",7} {"1-item",7} {"Empty",6} {"Other",6} {"MaxLf",6}");
        writer.WriteLine(new string('-', 102));

        var totalTaxa = 0;
        var totalHeadings = 0;
        foreach (var (definition, result) in results) {
            var fileName = Path.GetFileName(result.OutputPath);
            if (fileName.Length > 55) fileName = fileName[..52] + "...";
            var m = result.Metrics;
            var ratio = result.TotalEntries > 0 ? (double)result.HeadingCount / result.TotalEntries : 0;
            writer.WriteLine($"{fileName,-55} {result.TotalEntries,7} {result.HeadingCount,6} {ratio,7:F3} {m?.SingleItemHeadings ?? 0,7} {m?.EmptyHeadings ?? 0,6} {m?.OtherUnknownHeadings ?? 0,6} {m?.MaxLeafSize ?? 0,6}");
            totalTaxa += result.TotalEntries;
            totalHeadings += result.HeadingCount;
        }

        writer.WriteLine(new string('-', 102));
        writer.WriteLine($"{"TOTAL",-55} {totalTaxa,7} {totalHeadings,6}");
    }

    /// <summary>
    /// Writes <c>structure-metrics.json</c> containing per-list metrics and auto-split decisions.
    /// This file can be passed to <c>--compare</c> on a future run for A/B testing.
    /// </summary>
    private static void WriteMetricsJson(string outputDir, List<(WikipediaListDefinition Definition, WikipediaListResult Result)> results) {
        if (results.Count == 0) {
            return;
        }

        var datasetVersion = results[0].Result.DatasetVersion;
        var jsonPath = Path.Combine(outputDir, "structure-metrics.json");

        // Merge with any existing sidecar (keyed by output filename) so a partial run — `--list`,
        // `--status`, `--taxa-group` — keeps the metrics for the lists it DIDN'T regenerate instead of
        // wiping their cached taxa counts. Prior entries from a different dataset release are discarded:
        // their counts would be misleading against the current DB.
        var merged = new Dictionary<string, ListStructureMetrics>(StringComparer.OrdinalIgnoreCase);
        if (File.Exists(jsonPath)) {
            try {
                var existing = JsonSerializer.Deserialize<GenerationMetricsReport>(File.ReadAllText(jsonPath));
                if (existing != null && string.Equals(existing.DatasetVersion, datasetVersion, StringComparison.Ordinal)) {
                    foreach (var m in existing.Lists) {
                        if (!string.IsNullOrEmpty(m.FileName)) merged[m.FileName] = m;
                    }
                }
            } catch {
                // Unreadable/old sidecar — just start fresh from this run's results.
            }
        }

        foreach (var r in results) {
            if (r.Result.Metrics is { FileName.Length: > 0 } m) merged[m.FileName] = m;
        }

        var report = new GenerationMetricsReport {
            GeneratedAt = DateTimeOffset.UtcNow.ToString("yyyy-MM-ddTHH:mm:ssZ", System.Globalization.CultureInfo.InvariantCulture),
            DatasetVersion = datasetVersion,
            Lists = merged.Values.OrderBy(m => m.FileName, StringComparer.OrdinalIgnoreCase).ToList()
        };

        var options = new JsonSerializerOptions { WriteIndented = true };
        File.WriteAllText(jsonPath, JsonSerializer.Serialize(report, options));
        AnsiConsole.MarkupLine($"[grey]Metrics saved to[/] {jsonPath} [grey]({report.Lists.Count} lists)[/]");
    }

    /// <summary>
    /// Prints a console summary of lists with structural problems (FRAGMENTED, OVER-SPLIT, etc.),
    /// limited to the first 10 problematic lists.
    /// </summary>
    private static void ShowProblemsSummary(List<(WikipediaListDefinition Definition, WikipediaListResult Result)> results) {
        var problemLists = results
            .Where(r => r.Result.Metrics?.Problems.Count > 0)
            .ToList();

        if (problemLists.Count == 0) {
            return;
        }

        AnsiConsole.MarkupLine($"\n[yellow]Problems detected in {problemLists.Count} list(s):[/]");
        foreach (var (definition, result) in problemLists.Take(10)) {
            var fileName = Path.GetFileName(result.OutputPath);
            foreach (var problem in result.Metrics!.Problems) {
                AnsiConsole.MarkupLine($"  [grey]{fileName}:[/] [yellow]{Markup.Escape(problem)}[/]");
            }
        }
        if (problemLists.Count > 10) {
            AnsiConsole.MarkupLine($"  [grey]... and {problemLists.Count - 10} more (see report)[/]");
        }
    }

    /// <summary>
    /// Loads a previous <c>structure-metrics.json</c> and displays a side-by-side comparison
    /// table showing heading count and single-item heading deltas per list, with IMPROVED/DEGRADED/UNCHANGED status.
    /// </summary>
    private static void RunComparison(string compareFile, List<(WikipediaListDefinition Definition, WikipediaListResult Result)> results) {
        if (!File.Exists(compareFile)) {
            AnsiConsole.MarkupLine($"[red]Comparison file not found:[/] {compareFile}");
            return;
        }

        GenerationMetricsReport? previous;
        try {
            var json = File.ReadAllText(compareFile);
            previous = JsonSerializer.Deserialize<GenerationMetricsReport>(json);
        } catch (Exception ex) {
            AnsiConsole.MarkupLine($"[red]Failed to parse comparison file:[/] {ex.Message}");
            return;
        }

        if (previous?.Lists == null || previous.Lists.Count == 0) {
            AnsiConsole.MarkupLine("[yellow]Comparison file contains no list data.[/]");
            return;
        }

        var previousByFile = previous.Lists.ToDictionary(m => m.FileName, StringComparer.OrdinalIgnoreCase);
        AnsiConsole.MarkupLine($"\n[bold]COMPARISON[/] (vs {previous.GeneratedAt})");

        var table = new Table();
        table.AddColumn(new TableColumn("File").Width(50));
        table.AddColumn(new TableColumn("Taxa").RightAligned());
        table.AddColumn(new TableColumn("Headings").RightAligned());
        table.AddColumn(new TableColumn("Delta Hdg").RightAligned());
        table.AddColumn(new TableColumn("1-item").RightAligned());
        table.AddColumn(new TableColumn("Delta 1-item").RightAligned());
        table.AddColumn(new TableColumn("Status"));

        foreach (var (definition, result) in results) {
            var fileName = Path.GetFileName(result.OutputPath);
            var m = result.Metrics;
            if (m == null) continue;

            if (previousByFile.TryGetValue(fileName, out var prev)) {
                var deltaH = m.HeadingCount - prev.HeadingCount;
                var delta1 = m.SingleItemHeadings - prev.SingleItemHeadings;
                var status = deltaH < 0 ? "[green]IMPROVED[/]"
                    : deltaH > 0 ? "[red]DEGRADED[/]"
                    : "[grey]UNCHANGED[/]";
                var deltaHStr = deltaH == 0 ? "0" : deltaH > 0 ? $"[red]+{deltaH}[/]" : $"[green]{deltaH}[/]";
                var delta1Str = delta1 == 0 ? "0" : delta1 > 0 ? $"[red]+{delta1}[/]" : $"[green]{delta1}[/]";

                table.AddRow(
                    Markup.Escape(fileName.Length > 50 ? fileName[..47] + "..." : fileName),
                    m.TotalTaxa.ToString(),
                    m.HeadingCount.ToString(),
                    deltaHStr,
                    m.SingleItemHeadings.ToString(),
                    delta1Str,
                    status);
            } else {
                table.AddRow(
                    Markup.Escape(fileName.Length > 50 ? fileName[..47] + "..." : fileName),
                    m.TotalTaxa.ToString(),
                    m.HeadingCount.ToString(),
                    "[grey]NEW[/]",
                    m.SingleItemHeadings.ToString(),
                    "[grey]NEW[/]",
                    "[blue]NEW[/]");
            }
        }

        AnsiConsole.Write(table);
    }

    internal static string ResolveConfigPath(PathsService paths, string? overridePath) {
        if (!string.IsNullOrWhiteSpace(overridePath)) {
            return Path.GetFullPath(overridePath);
        }

        return Path.Combine(paths.BaseDirectory, "rules", "wikipedia-lists.yml");
    }

    private static string ResolveTemplatesDir(PathsService paths, string? overridePath) {
        if (!string.IsNullOrWhiteSpace(overridePath)) {
            return Path.GetFullPath(overridePath);
        }

        return Path.Combine(paths.BaseDirectory, "rules", "wikipedia", "templates");
    }

    private static string ResolveRulesPath(PathsService paths, string? overridePath) {
        if (!string.IsNullOrWhiteSpace(overridePath)) {
            return Path.GetFullPath(overridePath);
        }

        return Path.Combine(paths.BaseDirectory, "rules", "rules-list.txt");
    }

    private static string? ResolveTaxonRulesPath(PathsService paths, string? rulesPath) {
        // Look for taxon-rules.yml in the same directory as the legacy rules file
        var rulesDir = Path.GetDirectoryName(rulesPath) ?? Path.Combine(paths.BaseDirectory, "rules");
        var taxonRulesPath = Path.Combine(rulesDir, "taxon-rules.yml");
        return File.Exists(taxonRulesPath) ? taxonRulesPath : null;
    }

    internal static string ResolveOutputDir(PathsService paths, string? overridePath) {
        if (!string.IsNullOrWhiteSpace(overridePath)) {
            return Path.GetFullPath(overridePath);
        }

        // Use dedicated wikipedia output dir from paths.ini, fallback to datastore subdir
        var configuredPath = paths.GetWikipediaOutputDirectory();
        if (!string.IsNullOrWhiteSpace(configuredPath)) {
            return Path.GetFullPath(configuredPath);
        }

        // Fallback: use datastore_dir/wikipedia-lists if datastore is configured
        var datastoreDir = paths.GetDatastoreDir();
        if (!string.IsNullOrWhiteSpace(datastoreDir)) {
            return Path.Combine(Path.GetFullPath(datastoreDir), "wikipedia-lists");
        }

        // Last resort: relative to the base directory
        return Path.Combine(paths.BaseDirectory, "output", "wikipedia");
    }

    /// <summary>
    /// Narrows the list set by id, preset (threat status) and/or taxa group. Filters compose with AND
    /// across kinds and OR within a kind, so <c>--status cr --taxa-group mammals birds</c> yields
    /// {mammals-cr, birds-cr}. With no filters the full set is returned (the usual "generate all").
    /// </summary>
    private static IReadOnlyList<WikipediaListDefinition> FilterDefinitions(
        IReadOnlyList<WikipediaListDefinition> definitions,
        string[]? ids,
        string[]? statuses,
        string[]? taxaGroups) {

        IEnumerable<WikipediaListDefinition> result = definitions;

        if (ids is { Length: > 0 }) {
            var wanted = new HashSet<string>(ids.Select(id => id.Trim()), StringComparer.OrdinalIgnoreCase);
            result = result.Where(def => wanted.Contains(def.Id));
        }
        if (statuses is { Length: > 0 }) {
            var wanted = new HashSet<string>(statuses.Select(s => s.Trim()), StringComparer.OrdinalIgnoreCase);
            result = result.Where(def => def.Preset is not null && wanted.Contains(def.Preset));
        }
        if (taxaGroups is { Length: > 0 }) {
            var wanted = new HashSet<string>(taxaGroups.Select(s => s.Trim()), StringComparer.OrdinalIgnoreCase);
            result = result.Where(def => def.TaxaGroup is not null && wanted.Contains(def.TaxaGroup));
        }

        return result.ToList();
    }

    /// <summary>Builds a human-readable description of the active generation filters, or null if none.</summary>
    private static string? DescribeFilters(Settings settings) {
        var parts = new List<string>();
        if (settings.ListIds is { Length: > 0 }) {
            parts.Add($"list [white]{Markup.Escape(string.Join(", ", settings.ListIds))}[/]");
        }
        if (settings.Statuses is { Length: > 0 }) {
            parts.Add($"status [white]{Markup.Escape(string.Join(", ", settings.Statuses))}[/]");
        }
        if (settings.TaxaGroups is { Length: > 0 }) {
            parts.Add($"taxa group [white]{Markup.Escape(string.Join(", ", settings.TaxaGroups))}[/]");
        }
        return parts.Count == 0 ? null : string.Join(" and ", parts);
    }

    // Whether the IUCN CSV database has the common name and synonym tables (exports from 2026-2 on).
    private static bool CsvHasNameTables(string path) {
        try {
            using var connection = BeastieBot3.SiteBuild.SiteIucnCsvReader.OpenReadOnly(path);
            return BeastieBot3.Iucn.Sources.IucnExportTaxonNames.HasNameTables(connection);
        } catch (Microsoft.Data.Sqlite.SqliteException) {
            return false;
        }
    }
}
