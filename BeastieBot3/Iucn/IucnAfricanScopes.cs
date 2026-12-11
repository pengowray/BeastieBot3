using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using BeastieBot3.Configuration;
using BeastieBot3.Web.Endpoints;

// The African regions in rules/iucn-african-scopes.csv. Since release 2026-2 the IUCN API returns an
// empty scopes[] for assessments whose only regions are African (Pan-Africa, Eastern Africa,
// S. Africa FW ...), in the taxon records and in the assessment payloads. The CSV export has the
// regions of the latest assessments only, so site build-db takes the older ones' from this file.

namespace BeastieBot3.Iucn;

internal sealed class IucnAfricanScopes {
    public const string FileName = "iucn-african-scopes.csv";
    private const string Header = "assessment_id,regions";

    public static readonly IucnAfricanScopes None = new(new Dictionary<long, IReadOnlyList<string>>(), null);

    private readonly IReadOnlyDictionary<long, IReadOnlyList<string>> _byAssessment;

    private IucnAfricanScopes(IReadOnlyDictionary<long, IReadOnlyList<string>> byAssessment, string? sourcePath) {
        _byAssessment = byAssessment;
        SourcePath = sourcePath;
    }

    /// The file they came from, or null when there was none.
    public string? SourcePath { get; }

    public int Count => _byAssessment.Count;

    /// The assessment's regions in IUCN's order; empty when the file does not have it.
    public IReadOnlyList<string> RegionsOf(long assessmentId) =>
        _byAssessment.TryGetValue(assessmentId, out var regions) ? regions : Array.Empty<string>();

    /// The one region the site stores: the first, as SiteBuildRules.ScopeFromApi takes the first of the
    /// API's scopes; null when the file does not have the assessment.
    public string? ScopeOf(long assessmentId) => RegionsOf(assessmentId).FirstOrDefault();

    /// The file in the editable rules folder, else the build-output copy; none when neither exists.
    public static IucnAfricanScopes LoadForPaths(PathsService paths) {
        var rules = RulesPaths.Resolve(paths);
        var fromSource = LoadFromRulesDir(rules.SourceRulesDir);
        return fromSource.SourcePath is not null ? fromSource : LoadFromRulesDir(rules.BuildOutputRulesDir);
    }

    private static IucnAfricanScopes LoadFromRulesDir(string? rulesDir) {
        if (string.IsNullOrWhiteSpace(rulesDir)) {
            return None;
        }
        var path = Path.Combine(rulesDir, FileName);
        return File.Exists(path) ? Parse(File.ReadLines(path), path) : None;
    }

    /// Reads the file's lines. Lines that start with # are comments. A row without an assessment id and a
    /// region, or an assessment listed twice, throws <see cref="InvalidOperationException"/> with the
    /// file and line number.
    public static IucnAfricanScopes Parse(IEnumerable<string> lines, string? sourcePath = null) {
        var byAssessment = new Dictionary<long, IReadOnlyList<string>>();
        var number = 0;
        foreach (var line in lines) {
            number++;
            if (string.IsNullOrWhiteSpace(line) || line.StartsWith('#') || line.Trim() == Header) {
                continue;
            }
            var comma = line.IndexOf(',');
            var regions = comma < 0
                ? Array.Empty<string>()
                : line[(comma + 1)..].Split(';', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries);
            if (regions.Length == 0 || !long.TryParse(line.AsSpan(0, comma), NumberStyles.None, CultureInfo.InvariantCulture, out var id)) {
                throw new InvalidOperationException($"{sourcePath ?? FileName}, line {number}: expected an assessment id, a comma and at least one region.");
            }
            if (!byAssessment.TryAdd(id, regions)) {
                throw new InvalidOperationException($"{sourcePath ?? FileName}, line {number}: assessment {id} is listed twice.");
            }
        }
        return new IucnAfricanScopes(byAssessment, sourcePath);
    }
}
