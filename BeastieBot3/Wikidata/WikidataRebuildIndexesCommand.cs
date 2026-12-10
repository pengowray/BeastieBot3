// WikidataRebuildIndexesCommand.cs
// CLI command that rebuilds lookup indexes in the Wikidata cache database.
// Regenerates taxon name and P141 indexes for improved query performance.

using System;
using System.ComponentModel;
using System.Threading;
using System.Threading.Tasks;
using Spectre.Console;
using Spectre.Console.Cli;
using BeastieBot3.Configuration;

namespace BeastieBot3.Wikidata;

public sealed class WikidataRebuildIndexesSettings : CommonSettings {
    [CommandOption("--wikidata-cache <PATH>")]
    [Description("Override path to the Wikidata cache SQLite database (defaults to Datastore:wikidata_cache_sqlite).")]
    public string? WikidataCache { get; init; }

    [CommandOption("--force")]
    [Description("Delete the name index and rebuild it from item data already downloaded; with --include-p141, also delete and re-extract all P141 statements and references.")]
    public bool Force { get; init; }

    [CommandOption("--include-p141")]
    [Description("Also extract the P141 statements and their references from the downloaded item data, when the Wikidata cache has no P141 statements yet. With --force, delete all stored P141 statements and references and extract them again.")]
    public bool IncludeP141 { get; init; }
}

[CommandInfo("wikidata rebuild-indexes", CommandKind.Mutates,
    "Add missing entries to the Wikidata cache's name index (used to find a taxon's Wikidata item by scientific name) from item data already downloaded. --include-p141 also extracts P141 statements and references, if the cache has no P141 statements yet. wikidata cache-entities already indexes each item it downloads and extracts its P141 statements, so this command is only for repairs.",
    Reason = "Rebuilds lookup indexes from cached Wikidata JSON; --force replaces existing rows.",
    Rerun = RerunEffect.IdempotentAdd,
    RerunNote = "With --force, the command deletes the name index and rebuilds it from the downloaded items.",
    Examples = new[] {
        "wikidata rebuild-indexes",
        "wikidata rebuild-indexes --force",
        "wikidata rebuild-indexes --include-p141"
    })]
public sealed class WikidataRebuildIndexesCommand : AsyncCommand<WikidataRebuildIndexesSettings> {
    public override Task<int> ExecuteAsync(CommandContext context, WikidataRebuildIndexesSettings settings, CancellationToken cancellationToken) {
        _ = context;
        var paths = settings.CreatePaths();

        string cachePath;
        try {
            cachePath = paths.ResolveWikidataCachePath(settings.WikidataCache);
        }
        catch (Exception ex) {
            AnsiConsole.MarkupLineInterpolated($"[red]{Markup.Escape(ex.Message)}[/]");
            return Task.FromResult(-1);
        }

        AnsiConsole.MarkupLineInterpolated($"[grey]Wikidata cache:[/] {Markup.Escape(cachePath)}");
        using var store = WikidataCacheStore.Open(cachePath);

        try {
            var inserted = store.RebuildTaxonNameIndex(settings.Force, cancellationToken);
            if (inserted == 0 && !settings.Force) {
                AnsiConsole.MarkupLine("[green]Normalized taxon-name index is already up to date.[/]");
            }
            else {
                var action = settings.Force ? "recreated" : "filled";
                AnsiConsole.MarkupLineInterpolated($"[green]Successfully {action} normalized taxon-name index entries ({inserted:n0} new rows).[/]");
            }

            if (settings.IncludeP141) {
                var p141Result = store.RebuildP141Tables(settings.Force, cancellationToken);
                if (p141Result.WasSkipped) {
                    AnsiConsole.MarkupLine("[green]P141 statements already exist. Re-run with --force to rebuild from scratch.[/]");
                }
                else {
                    AnsiConsole.MarkupLineInterpolated($"[green]Rebuilt P141 cache for {p141Result.EntitiesProcessed:n0} entities ({p141Result.StatementsInserted:n0} statements, {p141Result.ReferencesInserted:n0} references).[/]");
                    if (p141Result.JsonFailures > 0) {
                        AnsiConsole.MarkupLineInterpolated($"[yellow]Skipped {p141Result.JsonFailures:n0} entities due to JSON parse errors.[/]");
                    }
                }
            }

            return Task.FromResult(0);
        }
        catch (OperationCanceledException) {
            AnsiConsole.MarkupLine("[yellow]Index rebuild canceled.[/]");
            return Task.FromResult(-2);
        }
    }
}
