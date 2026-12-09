using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Spectre.Console;
using Spectre.Console.Cli;
using BeastieBot3.Configuration;
using BeastieBot3.Infrastructure;
using BeastieBot3.Iucn;
using BeastieBot3.Taxonomy;
using BeastieBot3.WikipediaLists;

// First step in common-names workflow. Creates the CommonNameStore database schema,
// imports all taxa from IUCN CSV database (sis_id, scientific_name, kingdom, etc.),
// and loads caps.txt rules. Must run before common-names aggregate. Reads from
// paths.ini [Datastore] iucn_sqlite_from_csv and common_names_sqlite.

namespace BeastieBot3.CommonNames;

/// <summary>
/// Initializes the common name store, importing taxa from IUCN and caps rules from caps.txt.
/// </summary>
[CommandInfo("common-names init", CommandKind.Mutates,
    "Initialize the common name store with taxa from IUCN and caps rules. Safe to re-run (uses upsert).",
    Reason = "Initializes the common name store via upsert (idempotent).",
    Rerun = RerunEffect.IdempotentAdd,
    Examples = new[] {
        "common-names init",
        "common-names init --aggregate",
        "common-names init --limit 1000",
        "common-names init --skip-taxa"
    })]
internal sealed class CommonNameInitCommand : AsyncCommand<CommonNameInitCommand.Settings> {
    public sealed class Settings : CommonSettings {
        [CommandOption("-d|--database <PATH>")]
        [Description("Path to the common names SQLite database. Defaults to paths.ini value.")]
        public string? DatabasePath { get; init; }

        [CommandOption("--caps-file <PATH>")]
        [Description("Path to caps.txt file. Defaults to rules/caps.txt.")]
        public string? CapsFilePath { get; init; }

        [CommandOption("--iucn-database <PATH>")]
        [Description("Path to the IUCN SQLite database. Defaults to paths.ini value.")]
        public string? IucnDatabasePath { get; init; }

        [CommandOption("--skip-taxa")]
        [Description("Skip importing taxa (only import caps rules).")]
        public bool SkipTaxa { get; init; }

        [CommandOption("--skip-caps")]
        [Description("Skip importing caps rules (only import taxa).")]
        public bool SkipCaps { get; init; }

        [CommandOption("--limit <N>")]
        [Description("Limit number of taxa to import (for testing).")]
        public int? Limit { get; init; }

        [CommandOption("--aggregate")]
        [Description("Also run the common-names aggregate pass once init completes (equivalent to running 'common-names aggregate' afterward).")]
        public bool Aggregate { get; init; }
    }

    public override async Task<int> ExecuteAsync(CommandContext context, Settings settings, CancellationToken cancellationToken) {
        var paths = settings.CreatePaths();

        // Resolve database paths
        var commonNameDbPath = paths.ResolveCommonNameStorePath(settings.DatabasePath, "--database");
        AnsiConsole.MarkupLine($"[blue]Common name store:[/] {commonNameDbPath}");

        using var store = CommonNameStore.Open(commonNameDbPath);

        // Import caps rules
        if (!settings.SkipCaps) {
            await ImportCapsRulesAsync(store, settings.CapsFilePath);
        }

        // Import taxa from IUCN
        if (!settings.SkipTaxa) {
            var iucnDbPath = paths.ResolveIucnDatabasePath(settings.IucnDatabasePath, "--iucn-database");
            await ImportIucnTaxaAsync(store, iucnDbPath, settings.Limit);
        }

        // Show statistics after init
        ShowStatistics(store, "Common name store initialized:");

        // Run aggregation if requested
        if (settings.Aggregate) {
            AnsiConsole.WriteLine();
            AnsiConsole.MarkupLine("[yellow]Running aggregation from all sources...[/]");
            AnsiConsole.WriteLine();

            var aggregateCommand = new CommonNameAggregateCommand();
            var aggregateSettings = new CommonNameAggregateCommand.Settings {
                SettingsDir = settings.SettingsDir,
                IniFile = settings.IniFile,
                DatabasePath = commonNameDbPath,
                IucnDatabasePath = settings.IucnDatabasePath,
                Source = "all",
                Limit = settings.Limit
            };
            await aggregateCommand.ExecuteAsync(context, aggregateSettings, cancellationToken);
        }

        return 0;
    }

    private static void ShowStatistics(CommonNameStore store, string title) {
        var stats = store.GetStatistics();
        AnsiConsole.WriteLine();
        AnsiConsole.MarkupLine($"[green]{title}[/]");
        var table = new Table();
        table.AddColumn("Metric");
        table.AddColumn(new TableColumn("Count").RightAligned());
        table.AddRow("Taxa", stats.TaxaCount.ToString("N0"));
        table.AddRow("Synonyms", stats.SynonymCount.ToString("N0"));
        table.AddRow("Common Names", stats.CommonNameCount.ToString("N0"));
        table.AddRow(AmbiguousReportText.SummaryLabel, store.GetAmbiguousNames("en").Count.ToString("N0"));
        table.AddRow("Caps Rules", store.GetCapsRuleCount().ToString("N0"));
        AnsiConsole.Write(table);
    }

    private static Task ImportCapsRulesAsync(CommonNameStore store, string? capsFilePath) {
        return Task.Run(() => {
            AnsiConsole.MarkupLine("[yellow]Importing caps rules...[/]");

            string path;
            try {
                path = capsFilePath ?? CapsFileParser.GetDefaultCapsFilePath();
            }
            catch (FileNotFoundException ex) {
                AnsiConsole.MarkupLine($"[red]Warning:[/] {ex.Message}");
                return;
            }

            AnsiConsole.MarkupLine($"[blue]Caps file:[/] {path}");

            var rules = CapsFileParser.ParseFile(path);
            var imported = 0;

            AnsiConsole.Status()
                .Spinner(Spinner.Known.Dots)
                .Start("Loading caps rules...", ctx => {
                    foreach (var rule in rules) {
                        store.InsertCapsRule(rule.LowercaseWord, rule.CorrectForm, rule.Examples);
                        imported++;
                    }
                });

            AnsiConsole.MarkupLine($"[green]Imported {imported:N0} caps rules[/]");
        });
    }

    private static Task ImportIucnTaxaAsync(CommonNameStore store, string iucnDbPath, int? limit) {
        return Task.Run(() => {
            AnsiConsole.MarkupLine("[yellow]Importing IUCN taxa...[/]");
            AnsiConsole.MarkupLine($"[blue]IUCN database:[/] {iucnDbPath}");

            if (!File.Exists(iucnDbPath)) {
                AnsiConsole.MarkupLine($"[red]Error:[/] IUCN database not found: {iucnDbPath}");
                return;
            }

            var runId = store.BeginImportRun("taxa_iucn");
            var processed = 0;
            var added = 0;
            var errors = 0;

            // Open connection to IUCN database
            using var iucnConnection = new Microsoft.Data.Sqlite.SqliteConnection($"Data Source={iucnDbPath};Mode=ReadOnly");
            iucnConnection.Open();
            var iucnRepo = new IucnTaxonomyRepository(iucnConnection);

            // Get unique taxa from IUCN
            var seenTaxonIds = new HashSet<long>();

            // Total is unknown unless a limit is set (0 => indeterminate; the count still shows).
            ProgressConsole.Run("[green]Importing taxa[/]", limit ?? 0, progress => {
                    foreach (var row in iucnRepo.ReadRows(0, System.Threading.CancellationToken.None)) {
                        if (limit.HasValue && added >= limit.Value) {
                            break;
                        }

                        // Skip if we've already seen this taxon (we want unique taxa, not assessments)
                        if (!seenTaxonIds.Add(row.TaxonId)) {
                            continue;
                        }

                        try {
                            processed++;
                            progress.Increment(1);

                            // Determine the canonical name and rank
                            var scientificName = row.ScientificNameTaxonomy ?? row.ScientificNameAssessments;
                            if (string.IsNullOrWhiteSpace(scientificName)) {
                                scientificName = ScientificNameHelper.BuildFromParts(row.GenusName, row.SpeciesName, row.InfraName);
                            }

                            if (string.IsNullOrWhiteSpace(scientificName)) {
                                errors++;
                                continue;
                            }

                            var canonicalName = ScientificNameNormalizer.Normalize(scientificName);
                            if (canonicalName == null) {
                                errors++;
                                continue;
                            }

                            // Determine rank
                            var rank = DetermineRank(row);

                            // Derive extinction from the IUCN category. The view stores the
                            // full text ("Extinct" / "Extinct in the Wild"), so resolve it to
                            // a code first; only the global EX/EW categories count as extinct
                            // (RE is regionally extinct but globally extant). IUCN carries no
                            // fossil signal, so is_fossil stays false (unknowable here).
                            var status = IucnRedlistStatus.ResolveFromDatabase(row.RedlistCategory ?? string.Empty, null, null);
                            var isExtinct = status.Code is "EX" or "EW";

                            // Insert or update the taxon
                            var taxonId = store.InsertOrUpdateTaxon(
                                canonicalName: canonicalName,
                                originalName: scientificName,
                                rank: rank,
                                kingdom: row.KingdomName,
                                isExtinct: isExtinct,
                                isFossil: false,
                                validityStatus: "valid",
                                primarySource: "iucn",
                                primarySourceId: row.TaxonId.ToString()
                            );

                            // Generate and insert synonym variants
                            InsertSynonymVariants(store, taxonId, row);

                            added++;
                        }
                        catch (Exception ex) {
                            errors++;
                            if (errors <= 5) {
                                AnsiConsole.MarkupLine($"[red]Error processing taxon {row.TaxonId}:[/] {ex.Message}");
                            }
                        }
                    }
                });

            store.CompleteImportRun(runId, processed, added, 0, errors);
            AnsiConsole.MarkupLine($"[green]Imported {added:N0} taxa ({errors:N0} errors)[/]");
        });
    }

    private static void InsertSynonymVariants(CommonNameStore store, long taxonId, IucnTaxonomyRow row) {
        // Generate variants from the taxonomy parts
        var variants = ScientificNameNormalizer.GenerateVariants(
            row.GenusName,
            null, // IUCN doesn't have subgenus in the main taxonomy table
            row.SpeciesName,
            row.InfraName,
            row.InfraType
        );

        foreach (var variant in variants) {
            if (variant.VariantType != "canonical") {
                store.InsertSynonym(
                    taxonId,
                    variant.NormalizedForm,
                    variant.OriginalForm,
                    "constructed",
                    variant.VariantType
                );
            }
        }
    }

    private static string DetermineRank(IucnTaxonomyRow row) {
        if (!string.IsNullOrWhiteSpace(row.InfraName)) {
            return string.IsNullOrWhiteSpace(row.InfraType)
                ? "subspecies"
                : row.InfraType.ToLowerInvariant() switch {
                    "var." or "variety" => "variety",
                    "f." or "forma" => "form",
                    _ => "subspecies"
                };
        }
        if (!string.IsNullOrWhiteSpace(row.SpeciesName)) {
            return "species";
        }
        return "genus";
    }
}
