using System.ComponentModel;
using System.Globalization;
using System.Text;
using System.Text.Json;
using BeastieBot3.Configuration;
using BeastieBot3.Infrastructure;
using BeastieBot3.SiteBuild;
using BeastieBot3.Shared.Wikitext;
using Microsoft.Data.Sqlite;
using Spectre.Console;
using Spectre.Console.Cli;

// `iucn compare-sources`: for every assessment that both the CSV export and the IUCN API cache have,
// reads its IucnAssessmentDetail from each and compares what site build-db makes of them, field by
// field: the credit groups, the citation's authors, title parts and DOI, the countries, population
// size, generation length, population trend, criteria version and whether there are taxonomic notes.
// Prints a count per field (same, different, only in the API, only in the export) and writes a
// Markdown report with examples of each difference. It decides whether a field can be taken from the
// export first (site build-db --assessment-details export-first).
//
// The API payload may be older than the export: the cache keeps a payload from the release it was
// downloaded in, and IUCN sometimes corrects an assessment without giving it a new id.

namespace BeastieBot3.Iucn.Sources;

[CommandInfo("iucn compare-sources", CommandKind.ReadOnly,
    "Compare the assessment details in the IUCN CSV export's extra tables with the cached IUCN API payloads, field by field.",
    Examples = new[] {
        "iucn compare-sources",
        "iucn compare-sources --examples 20",
    })]
internal sealed class IucnCompareSourcesCommand : Command<IucnCompareSourcesCommand.Settings> {
    public sealed class Settings : CommonSettings {
        [CommandOption("--iucn-db <PATH>")]
        [Description("IUCN CSV export database. Default: Datastore:IUCN_sqlite_from_cvs in paths.ini.")]
        public string? IucnDatabase { get; init; }

        [CommandOption("--cache <PATH>")]
        [Description("IUCN API cache database. Default: Datastore:IUCN_api_cache_sqlite in paths.ini.")]
        public string? CacheDatabase { get; init; }

        [CommandOption("-o|--output <PATH>")]
        [Description("Markdown report to write. Default: a timestamped file in the reports folder.")]
        public string? OutputPath { get; init; }

        [CommandOption("--examples <N>")]
        [Description("Examples listed for each field that differs. Default: 8.")]
        public int Examples { get; init; } = 8;
    }

    public override int Execute(CommandContext context, Settings settings, CancellationToken cancellationToken) {
        _ = context;
        var paths = settings.CreatePaths();
        var csvPath = paths.ResolveIucnDatabasePath(settings.IucnDatabase, "--iucn-db");
        var cachePath = paths.ResolveIucnApiCachePath(settings.CacheDatabase);
        AnsiConsole.MarkupLineInterpolated($"[grey]IUCN CSV export:[/] {csvPath}");
        AnsiConsole.MarkupLineInterpolated($"[grey]IUCN API cache:[/] {cachePath}");

        using var csv = SiteIucnCsvReader.OpenReadOnly(csvPath);
        using var cache = SiteIucnCsvReader.OpenReadOnly(cachePath);
        if (!IucnExportAssessmentDetails.HasExportTables(csv)) {
            AnsiConsole.MarkupLine("[red]The CSV export database has no export_ tables. Import the export again with iucn import (2026-2 or later).[/]");
            return -1;
        }

        Dictionary<long, IucnAssessmentDetail> export = null!;
        AnsiConsole.Status().Start("Reading the CSV export", _ => export = IucnExportAssessmentDetails.Read(csv, null, cancellationToken));
        var wanted = export.Keys.ToHashSet();
        var api = new IucnAssessmentDetailSource(cache, null, IucnSourceOrder.ApiFirst);

        var comparison = new SourceComparison(settings.Examples);
        ProgressConsole.Run("Comparing with cached API payloads", wanted.Count, progress => {
            foreach (var fromApi in api.Read(wanted, cancellationToken)) {
                progress.Increment();
                comparison.Compare(fromApi, export[fromApi.AssessmentId]);
            }
        });
        comparison.OnlyInExport = wanted.Count - comparison.Compared;

        // Taxa: IUCN common names and synonyms, from the taxon records of the API cache.
        Dictionary<long, IucnTaxonNames> exportNames = null!;
        AnsiConsole.Status().Start("Reading the CSV export's names", _ => exportNames = IucnExportTaxonNames.Read(csv, null, cancellationToken));
        var stats = new SiteBuildStats();
        using (var command = cache.CreateCommand()) {
            command.CommandText = "SELECT root_sis_id, json FROM taxa";
            command.CommandTimeout = 0;
            using var reader = command.ExecuteReader();
            ProgressConsole.Run("Comparing names with cached API taxon records", exportNames.Count, progress => {
                while (reader.Read()) {
                    cancellationToken.ThrowIfCancellationRequested();
                    var taxonId = reader.GetInt64(0);
                    if (!exportNames.TryGetValue(taxonId, out var fromExport)) continue;
                    progress.Increment();
                    using var document = JsonDocument.Parse(reader.GetFieldValue<byte[]>(1));
                    if (!document.RootElement.TryGetProperty("taxon", out var taxon) || taxon.ValueKind != JsonValueKind.Object) continue;
                    comparison.CompareNames(IucnApiTaxonNames.FromTaxon(taxonId, taxon), fromExport, stats);
                }
            });
        }

        var table = new Table().AddColumns("Field", "Same", "Different", "Only in API", "Only in export");
        foreach (var field in comparison.Fields) {
            table.AddRow(field.Name, N(field.Same), N(field.Different), N(field.OnlyApi), N(field.OnlyExport));
        }
        AnsiConsole.MarkupLineInterpolated($"{comparison.Compared:N0} assessments in both sources; {comparison.OnlyInExport:N0} only in the export; {comparison.TaxaCompared:N0} taxa compared by name.");
        AnsiConsole.Write(table);

        var reportPath = ReportPathResolver.ResolveFilePath(paths, settings.OutputPath, explicitDirectory: null,
            fallbackBaseDirectory: Path.GetDirectoryName(csvPath), defaultFileName: $"iucn-compare-sources-{DateTimeOffset.Now:yyyyMMdd-HHmmss}.md");
        File.WriteAllText(reportPath, comparison.Markdown(csvPath, cachePath));
        AnsiConsole.MarkupLineInterpolated($"[grey]Report:[/] {reportPath}");
        return 0;
    }

    private static string N(int n) => n.ToString("N0", CultureInfo.InvariantCulture);
}

/// Counts per field, with examples of differences.
internal sealed class SourceComparison {
    internal sealed class Field(string name) {
        public string Name { get; } = name;
        public int Same, Different, OnlyApi, OnlyExport;
        public readonly List<(long AssessmentId, string Api, string Export)> Examples = [];
    }

    private readonly int _maxExamples;
    private readonly Dictionary<string, Field> _fields = new(StringComparer.Ordinal);

    public SourceComparison(int maxExamples) => _maxExamples = maxExamples;

    public int Compared { get; private set; }
    public int OnlyInExport { get; set; }
    public IEnumerable<Field> Fields => _fields.Values;

    public void Compare(IucnAssessmentDetail api, IucnAssessmentDetail export) {
        Compared++;
        Add("Credits (groups as stored)", api.AssessmentId, CreditsText(api), CreditsText(export));
        Add("Credits (names in any order)", api.AssessmentId, CreditsText(api, sorted: true), CreditsText(export, sorted: true));

        var apiParts = IucnCitationPartsParser.Parse(api).Parts;
        var exportParts = IucnCitationPartsParser.Parse(export).Parts;
        Add("Citation: authors", api.AssessmentId, AuthorsText(apiParts), AuthorsText(exportParts));
        Add("Citation: authors' full given names", api.AssessmentId, GivenNamesText(apiParts), GivenNamesText(exportParts));
        Add("Citation: et al.", api.AssessmentId, apiParts is null ? null : apiParts.AuthorsEtAl ? "et al." : "", exportParts is null ? null : exportParts.AuthorsEtAl ? "et al." : "");
        Add("Citation: scientific name", api.AssessmentId, apiParts?.ScientificName, exportParts?.ScientificName);
        Add("Citation: subpopulation name", api.AssessmentId, apiParts?.SubpopulationName, exportParts?.SubpopulationName);
        Add("Citation: region", api.AssessmentId, apiParts?.RegionalScope, exportParts?.RegionalScope);
        Add("Citation: year", api.AssessmentId, apiParts?.Year.ToString(CultureInfo.InvariantCulture), exportParts?.Year.ToString(CultureInfo.InvariantCulture));
        Add("Citation: DOI (IUCN's own)", api.AssessmentId, apiParts?.Doi, exportParts?.Doi);
        Add("Citation: errata or amended annotation", api.AssessmentId,
            apiParts is null ? null : Annotation(apiParts), exportParts is null ? null : Annotation(exportParts));

        Add("Countries and areas (code, origin, presence)", api.AssessmentId, LocationsText(api), LocationsText(export));
        Add("Countries and areas: endemic flags", api.AssessmentId, EndemicText(api), EndemicText(export));
        Add("Population size", api.AssessmentId, Clean(api.PopulationSize), Clean(export.PopulationSize));
        Add("Generation length", api.AssessmentId, Clean(api.GenerationLength), Clean(export.GenerationLength));
        Add("Population trend", api.AssessmentId, Clean(api.PopulationTrend), Clean(export.PopulationTrend));
        Add("Criteria version", api.AssessmentId, SiteBuildRules.CriteriaVersion(api.CriteriaVersion), SiteBuildRules.CriteriaVersion(export.CriteriaVersion));
        Add("Has taxonomic notes", api.AssessmentId, Notes(api), Notes(export));
    }

    private void Add(string name, long assessmentId, string? api, string? export) {
        if (!_fields.TryGetValue(name, out var field)) {
            _fields[name] = field = new Field(name);
        }
        var a = string.IsNullOrEmpty(api) ? null : api;
        var e = string.IsNullOrEmpty(export) ? null : export;
        if (a is null && e is null) return;
        if (a is null) {
            field.OnlyExport++;
        } else if (e is null) {
            field.OnlyApi++;
        } else if (string.Equals(a, e, StringComparison.Ordinal)) {
            field.Same++;
            return;
        } else {
            field.Different++;
        }
        if (field.Examples.Count < _maxExamples) {
            field.Examples.Add((assessmentId, a ?? "(none)", e ?? "(none)"));
        }
    }

    private static string? Clean(string? text) => SiteBuildRules.NullIfBlank(text?.Trim());

    private static string? Notes(IucnAssessmentDetail detail) =>
        !detail.TaxonomicNotesKnown ? null : SiteBuildRules.HasText(detail.TaxonomicNotes) ? "yes" : "no";

    private static string Annotation(IucnCitationParts parts) =>
        parts.ErrataYear is { } errata ? $"errata {errata}" : parts.AmendsYear is { } amends ? $"amends {amends}" : "";

    private static string CreditsText(IucnAssessmentDetail detail, bool sorted = false) =>
        string.Join(" / ", AssessmentCreditsReader.Read(detail.Credits).Select(g =>
            $"{g.Type}{(g.IsFullOnly ? " (full)" : "")}: {string.Join("; ", sorted ? g.Names.Order(StringComparer.Ordinal) : g.Names)}"));

    public int TaxaCompared { get; private set; }

    /// Compares a taxon's IUCN common names and synonyms as site build-db stores them.
    public void CompareNames(IucnTaxonNames api, IucnTaxonNames export, SiteBuildStats stats) {
        TaxaCompared++;
        static string Common(IucnTaxonNames names) => string.Join("; ", SiteApiTaxaReader.CommonNames(names.CommonNames)
            .Select(n => $"{n.Name} [{n.Language}{(n.IsMain ? ", main" : "")}]").Distinct().Order(StringComparer.Ordinal));
        string Synonyms(IucnTaxonNames names) => string.Join("; ", SiteApiTaxaReader.Synonyms(names.Synonyms, stats)
            .Select(s => $"{s.Name} [{s.Authority}]").Distinct().Order(StringComparer.Ordinal));
        Add("Taxon: IUCN common names (name, language, main)", api.TaxonId, Common(api), Common(export));
        Add("Taxon: IUCN synonyms (name, authority)", api.TaxonId, Synonyms(api), Synonyms(export));
    }

    private static string? AuthorsText(IucnCitationParts? parts) =>
        parts is null ? null : string.Join("; ", parts.Authors.Select(a => $"{a.Display} [{a.Kind}]"));

    private static string? GivenNamesText(IucnCitationParts? parts) =>
        parts is null ? null : string.Join("; ", parts.Authors.Where(a => a.GivenNames is not null).Select(a => $"{a.Display} = {a.GivenNames}"));

    private static string LocationsText(IucnAssessmentDetail detail) =>
        string.Join(", ", detail.Locations
            .Select(l => $"{l.Code?.Trim().ToUpperInvariant()} {l.Origin} {l.Presence}")
            .Distinct(StringComparer.Ordinal)
            .Order(StringComparer.Ordinal));

    private static string EndemicText(IucnAssessmentDetail detail) =>
        string.Join(", ", detail.Locations.Where(l => l.IsEndemic).Select(l => l.Code?.Trim().ToUpperInvariant()).Distinct().Order(StringComparer.Ordinal));

    public string Markdown(string csvPath, string cachePath) {
        var text = new StringBuilder();
        text.AppendLine("# IUCN CSV export compared with the IUCN API cache");
        text.AppendLine();
        text.AppendLine(CultureInfo.InvariantCulture, $"- CSV export: `{csvPath}`");
        text.AppendLine(CultureInfo.InvariantCulture, $"- API cache: `{cachePath}`");
        text.AppendLine(CultureInfo.InvariantCulture, $"- Assessments in both: {Compared:N0}; only in the export: {OnlyInExport:N0}");
        text.AppendLine();
        text.AppendLine("| Field | Same | Different | Only in API | Only in export |");
        text.AppendLine("|---|---:|---:|---:|---:|");
        foreach (var field in Fields) {
            text.AppendLine(CultureInfo.InvariantCulture, $"| {field.Name} | {field.Same:N0} | {field.Different:N0} | {field.OnlyApi:N0} | {field.OnlyExport:N0} |");
        }
        foreach (var field in Fields.Where(f => f.Examples.Count > 0)) {
            text.AppendLine();
            text.AppendLine(CultureInfo.InvariantCulture, $"## {field.Name}");
            text.AppendLine();
            foreach (var (id, api, export) in field.Examples) {
                text.AppendLine(CultureInfo.InvariantCulture, $"- {(field.Name.StartsWith("Taxon:", StringComparison.Ordinal) ? "Taxon" : "Assessment")} {id}");
                text.AppendLine(CultureInfo.InvariantCulture, $"  - API: {Escape(api)}");
                text.AppendLine(CultureInfo.InvariantCulture, $"  - Export: {Escape(export)}");
            }
        }
        return text.ToString();
    }

    private static string Escape(string text) => text.Replace("|", "\\|", StringComparison.Ordinal).Replace("\n", " ", StringComparison.Ordinal);
}
