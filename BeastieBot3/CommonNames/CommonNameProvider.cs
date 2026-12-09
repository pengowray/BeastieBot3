using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using Microsoft.Data.Sqlite;
using BeastieBot3.Iucn;
using BeastieBot3.Iucn.Sources;
using BeastieBot3.Taxonomy;
using BeastieBot3.Wikidata;

// Retrieves the best common name for a taxon by querying the Wikidata cache and IUCN's
// names. Uses priority ordering: Wikidata P1843 claims (with English preferred), then
// IUCN's main English name, else its first English name (IucnTaxonNamesSource: the API
// cache's taxon record, else the CSV export). Caches results in memory to avoid repeated
// DB queries. Consumed by WikipediaListGenerator when there is no common names store, and
// by wikidata coverage-details. Reads Datastore:wikidata_cache_sqlite,
// Datastore:IUCN_api_cache_sqlite and the IUCN CSV database.

namespace BeastieBot3.CommonNames;

internal sealed class CommonNameProvider : IDisposable {
    private readonly SqliteConnection? _wikidataConnection;
    private readonly IucnTaxonNamesSource _iucnNames;
    private readonly Dictionary<string, IReadOnlyList<string>> _wikidataCache = new(StringComparer.OrdinalIgnoreCase);
    private readonly Dictionary<long, string?> _iucnCache = new();

    /// iucnCsvPath is the IUCN CSV export database; its names are used for taxa that have no record
    /// in the API cache. Any path may be null or name no file.
    public CommonNameProvider(string? wikidataPath, string? iucnApiPath, string? iucnCsvPath) {
        _wikidataConnection = OpenReadOnlyConnection(wikidataPath);
        _iucnNames = IucnTaxonNamesSource.Open(iucnApiPath, iucnCsvPath);
    }

    public string? GetBestCommonName(IucnTaxonomyRow row, IReadOnlyList<string>? entityIds, IEnumerable<string?>? extraScientificNames = null) {
        if (row is null) {
            throw new ArgumentNullException(nameof(row));
        }

        var disallowed = BuildScientificNameSet(row, extraScientificNames);
        var wikidata = GetWikidataCommonName(entityIds, disallowed);
        if (!string.IsNullOrWhiteSpace(wikidata)) {
            return wikidata;
        }

        var iucn = GetIucnCommonName(row.TaxonId.ToString(System.Globalization.CultureInfo.InvariantCulture), disallowed);
        return string.IsNullOrWhiteSpace(iucn) ? null : iucn;
    }

    public void Dispose() {
        _wikidataConnection?.Dispose();
        _iucnNames.Dispose();
    }

    private static SqliteConnection? OpenReadOnlyConnection(string? path) {
        if (string.IsNullOrWhiteSpace(path)) {
            return null;
        }

        var fullPath = Path.GetFullPath(path);
        if (!File.Exists(fullPath)) {
            return null;
        }

        var connectionString = new SqliteConnectionStringBuilder {
            DataSource = fullPath,
            Mode = SqliteOpenMode.ReadOnly
        }.ToString();

        var connection = new SqliteConnection(connectionString);
        connection.Open();
        return connection;
    }

    private string? GetWikidataCommonName(IReadOnlyList<string>? entityIds, HashSet<string> disallowed) {
        if (_wikidataConnection is null || entityIds is null) {
            return null;
        }

        foreach (var entityId in entityIds) {
            if (string.IsNullOrWhiteSpace(entityId)) {
                continue;
            }

            foreach (var candidate in GetWikidataNames(entityId.Trim())) {
                if (IsAcceptableCommonName(candidate, disallowed)) {
                    return candidate;
                }
            }
        }

        return null;
    }

    private IReadOnlyList<string> GetWikidataNames(string entityId) {
        if (_wikidataCache.TryGetValue(entityId, out var cached)) {
            return cached;
        }

        if (_wikidataConnection is null) {
            return Array.Empty<string>();
        }

        using var command = _wikidataConnection.CreateCommand();
        command.CommandText = "SELECT json FROM wikidata_entities WHERE entity_id=@id LIMIT 1";
        command.Parameters.AddWithValue("@id", entityId);
        var json = command.ExecuteScalar() as string;
        if (string.IsNullOrWhiteSpace(json)) {
            _wikidataCache[entityId] = Array.Empty<string>();
            return Array.Empty<string>();
        }

        try {
            var record = WikidataEntityParser.Parse(json);
            var englishNames = record.CommonNames
                .Where(name => name.Language.StartsWith("en", StringComparison.OrdinalIgnoreCase))
                .Select(name => name.Value.Trim())
                .Where(value => !string.IsNullOrWhiteSpace(value))
                .Distinct(StringComparer.OrdinalIgnoreCase)
                .ToList();

            IReadOnlyList<string> result = englishNames.Count == 0 ? Array.Empty<string>() : englishNames;
            _wikidataCache[entityId] = result;
            return result;
        }
        catch (JsonException) {
            _wikidataCache[entityId] = Array.Empty<string>();
            return Array.Empty<string>();
        }
        catch (InvalidOperationException) {
            _wikidataCache[entityId] = Array.Empty<string>();
            return Array.Empty<string>();
        }
    }

    private string? GetIucnCommonName(string? sisIdText, HashSet<string> disallowed) {
        if (string.IsNullOrWhiteSpace(sisIdText) || !long.TryParse(sisIdText, out var sisId)) {
            return null;
        }

        if (!_iucnCache.TryGetValue(sisId, out var preferred)) {
            preferred = _iucnNames.Get(sisId, System.Threading.CancellationToken.None) is { } names ? PreferredEnglishName(names) : null;
            _iucnCache[sisId] = preferred;
        }
        return IsAcceptableCommonName(preferred, disallowed) ? preferred : null;
    }

    /// IUCN's main English name of the taxon, else its first English name. A name with no
    /// language counts as English.
    internal static string? PreferredEnglishName(IucnTaxonNames names) {
        var english = names.CommonNames
            .Where(n => !string.IsNullOrWhiteSpace(n.Name)
                && (string.IsNullOrWhiteSpace(n.LanguageCode) || n.LanguageCode.StartsWith("en", StringComparison.OrdinalIgnoreCase)))
            .ToList();
        return (english.FirstOrDefault(n => n.IsMain) ?? english.FirstOrDefault())?.Name.Trim();
    }

    private static HashSet<string> BuildScientificNameSet(IucnTaxonomyRow row, IEnumerable<string?>? extras) {
        var set = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        void Add(string? value) {
            if (!string.IsNullOrWhiteSpace(value)) {
                set.Add(value.Trim());
            }
        }

        Add(row.ScientificNameTaxonomy);
        Add(row.ScientificNameAssessments);
        Add(ScientificNameHelper.BuildFromParts(row.GenusName, row.SpeciesName, row.InfraName));

        if (extras is not null) {
            foreach (var extra in extras) {
                Add(extra);
            }
        }

        return set;
    }

    private static bool IsAcceptableCommonName(string? candidate, HashSet<string> disallowed) {
        if (string.IsNullOrWhiteSpace(candidate)) {
            return false;
        }

        var trimmed = candidate.Trim();
        return trimmed.Length > 0 && !disallowed.Contains(trimmed);
    }
}
