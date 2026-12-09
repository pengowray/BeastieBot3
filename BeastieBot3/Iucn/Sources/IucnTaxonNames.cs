using System.Globalization;
using System.Text.Json;
using Microsoft.Data.Sqlite;

// A taxon's common names and synonyms, read from either source of IUCN data:
//
//   ApiPayload  taxon.common_names[] and taxon.synonyms[] of the cached /api/v4/taxa record
//               (IucnApiTaxonNames), or of the subpopulation_taxa[] entry that lists a subpopulation.
//   CsvExport   the export_common_names and export_synonyms tables `iucn import` writes since 2026-2
//               (IucnExportTaxonNames).
//
// Differences between the sources:
//   - The export names each common name's language ("Spanish; Castilian"); IucnExportLanguages gives
//     the API's ISO 639-2 code ("spa") for it.
//   - The export's synonyms have no infra_name or subpopulation_name. The infraspecific name is read
//     from the full name: the word after the rank marker ("Platemys radiolata ssp. spixii (Duméril &
//     Bibron, 1835)" gives "spixii").
//   - The export repeats a taxon's names once per assessment; `iucn import` keeps each row once.

namespace BeastieBot3.Iucn.Sources;

/// One common name: LanguageCode is the API's ISO 639-2 code ("eng"), IsMain IUCN's main name flag.
internal sealed record IucnCommonNameEntry(string Name, string? LanguageCode, bool IsMain);

/// One synonym as IUCN gives it: the full name with its authority, and its parts when IUCN gives them.
internal sealed record IucnSynonymEntry(
    string? FullName,
    string? Genus,
    string? Species,
    string? InfraType,
    string? InfraName,
    string? SubpopulationName,
    string? SpeciesAuthor,
    string? InfraAuthor);

internal sealed record IucnTaxonNames(
    long TaxonId,
    IucnDetailSource Source,
    IReadOnlyList<IucnCommonNameEntry> CommonNames,
    IReadOnlyList<IucnSynonymEntry> Synonyms) {
    /// The taxon's scientific name as the same source gives it (taxon.scientific_name, or the
    /// scientificName column of the export's name rows); null when the source has none.
    public string? ScientificName { get; init; }
}

internal static class IucnApiTaxonNames {
    /// The names in a taxon object (a record's taxon, or an entry of subpopulation_taxa[]).
    public static IucnTaxonNames FromTaxon(long taxonId, JsonElement taxon) => new(taxonId, IucnDetailSource.ApiPayload,
        CommonNames(taxon), Synonyms(taxon)) {
        ScientificName = ReadString(taxon, "scientific_name"),
    };

    private static List<IucnCommonNameEntry> CommonNames(JsonElement taxon) {
        var names = new List<IucnCommonNameEntry>();
        if (!taxon.TryGetProperty("common_names", out var array) || array.ValueKind != JsonValueKind.Array) return names;
        foreach (var entry in array.EnumerateArray()) {
            if (entry.ValueKind != JsonValueKind.Object || ReadString(entry, "name") is not { } name) continue;
            names.Add(new IucnCommonNameEntry(name, ReadString(entry, "language"), IsTrue(entry, "main")));
        }
        return names;
    }

    private static List<IucnSynonymEntry> Synonyms(JsonElement taxon) {
        var synonyms = new List<IucnSynonymEntry>();
        if (!taxon.TryGetProperty("synonyms", out var array) || array.ValueKind != JsonValueKind.Array) return synonyms;
        foreach (var entry in array.EnumerateArray()) {
            if (entry.ValueKind != JsonValueKind.Object) continue;
            synonyms.Add(new IucnSynonymEntry(ReadString(entry, "name"), ReadString(entry, "genus_name"), ReadString(entry, "species_name"),
                ReadString(entry, "infra_type"), ReadString(entry, "infra_name"), ReadString(entry, "subpopulation_name"),
                ReadString(entry, "species_author"), ReadString(entry, "infrarank_author")));
        }
        return synonyms;
    }

    private static bool IsTrue(JsonElement element, string property) =>
        element.TryGetProperty(property, out var value)
        && (value.ValueKind == JsonValueKind.True
            || (value.ValueKind == JsonValueKind.String && bool.TryParse(value.GetString(), out var parsed) && parsed));

    private static string? ReadString(JsonElement element, string property) {
        if (!element.TryGetProperty(property, out var value)) return null;
        return value.ValueKind switch {
            JsonValueKind.String => value.GetString(),
            JsonValueKind.Number => value.GetRawText(),
            _ => null,
        };
    }
}

internal static class IucnExportTaxonNames {
    private static readonly string[] RankMarkers = { "ssp.", "subsp.", "var.", "subvar.", "f.", "fma.", "forma", "fo." };

    /// True when the database has the export's name tables (`iucn import` since 2026-2).
    public static bool HasNameTables(SqliteConnection csv) => TableExists(csv, "export_common_names") && TableExists(csv, "export_synonyms");

    /// The names of the given taxa (every taxon when taxonIds is null), by taxon id; a taxon with no
    /// common name and no synonym in the export is left out. Names are in file order. A short list of
    /// taxa is read through the taxonId index; a long list or every taxon by reading both tables.
    public static Dictionary<long, IucnTaxonNames> Read(SqliteConnection csv, IReadOnlySet<long>? taxonIds, CancellationToken cancellationToken) {
        var common = new Dictionary<long, List<IucnCommonNameEntry>>();
        var synonyms = new Dictionary<long, List<IucnSynonymEntry>>();
        var scientificNames = new Dictionary<long, string>();
        if (HasNameTables(csv)) {
            var byIndex = taxonIds is not null && taxonIds.Count <= ByIndexLimit;
            foreach (var reader in Rows(csv, "SELECT taxonId, name, language, main, scientificName FROM export_common_names", taxonIds, byIndex)) {
                cancellationToken.ThrowIfCancellationRequested();
                if (TaxonId(reader) is not { } id || (taxonIds is not null && !taxonIds.Contains(id))) continue;
                if (Text(reader, 4) is { } scientificName) scientificNames.TryAdd(id, scientificName);
                if (Text(reader, 1) is not { } name) continue;
                if (!common.TryGetValue(id, out var list)) common[id] = list = [];
                list.Add(new IucnCommonNameEntry(name, IucnExportLanguages.Code(Text(reader, 2)),
                    string.Equals(Text(reader, 3), "true", StringComparison.OrdinalIgnoreCase)));
            }
            foreach (var reader in Rows(csv, "SELECT taxonId, name, genusName, speciesName, speciesAuthor, infraType, infrarankAuthor, scientificName FROM export_synonyms", taxonIds, byIndex)) {
                cancellationToken.ThrowIfCancellationRequested();
                if (TaxonId(reader) is not { } id || (taxonIds is not null && !taxonIds.Contains(id))) continue;
                if (Text(reader, 7) is { } scientificName) scientificNames.TryAdd(id, scientificName);
                if (!synonyms.TryGetValue(id, out var list)) synonyms[id] = list = [];
                var fullName = Text(reader, 1);
                var infraType = Text(reader, 5);
                list.Add(new IucnSynonymEntry(fullName, Text(reader, 2), Text(reader, 3), infraType,
                    infraType is null ? null : InfraNameFromFullName(fullName, Text(reader, 2), Text(reader, 3)),
                    SubpopulationName: null, Text(reader, 4), Text(reader, 6)));
            }
        }
        var result = new Dictionary<long, IucnTaxonNames>();
        foreach (var id in common.Keys.Union(synonyms.Keys)) {
            result[id] = new IucnTaxonNames(id, IucnDetailSource.CsvExport,
                common.TryGetValue(id, out var c) ? c : [], synonyms.TryGetValue(id, out var s) ? s : []) {
                ScientificName = scientificNames.GetValueOrDefault(id),
            };
        }
        return result;
    }

    // Up to this many taxa are read one at a time through the taxonId index.
    private const int ByIndexLimit = 1000;

    // The rows of a query in file order: for each wanted taxon in turn when byIndex, else the whole table.
    private static IEnumerable<SqliteDataReader> Rows(SqliteConnection csv, string select, IReadOnlySet<long>? taxonIds, bool byIndex) {
        using var command = csv.CreateCommand();
        if (!byIndex) {
            command.CommandText = select + " ORDER BY rowid";
            using var reader = command.ExecuteReader();
            while (reader.Read()) yield return reader;
            yield break;
        }
        command.CommandText = select + " WHERE taxonId = @id ORDER BY rowid";
        var parameter = command.Parameters.Add("@id", SqliteType.Integer);
        foreach (var id in taxonIds!) {
            parameter.Value = id;
            using var reader = command.ExecuteReader();
            while (reader.Read()) yield return reader;
        }
    }

    /// The word after the first rank marker that follows the genus and species in the full name
    /// ("Platemys radiolata ssp. spixii (Duméril & Bibron, 1835)" gives "spixii"); null when there is none.
    internal static string? InfraNameFromFullName(string? fullName, string? genus, string? species) {
        if (string.IsNullOrWhiteSpace(fullName)) return null;
        var words = fullName.Split(' ', StringSplitOptions.RemoveEmptyEntries);
        var start = 0;
        if (genus is not null && species is not null && words.Length >= 2
            && string.Equals(words[0], genus.Trim(), StringComparison.Ordinal) && string.Equals(words[1], species.Trim(), StringComparison.Ordinal)) {
            start = 2;
        }
        for (var i = start; i < words.Length - 1; i++) {
            if (RankMarkers.Contains(words[i], StringComparer.Ordinal)) {
                var name = words[i + 1];
                return name.Length > 0 && char.IsLower(name[0]) ? name : null;
            }
        }
        return null;
    }

    private static long? TaxonId(SqliteDataReader reader) =>
        !reader.IsDBNull(0) && long.TryParse(reader.GetValue(0).ToString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var id) ? id : null;

    private static string? Text(SqliteDataReader reader, int i) {
        if (reader.IsDBNull(i)) return null;
        var text = reader.GetValue(i).ToString();
        return string.IsNullOrWhiteSpace(text) ? null : text;
    }

    private static bool TableExists(SqliteConnection connection, string table) {
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = @name";
        command.Parameters.AddWithValue("@name", table);
        return command.ExecuteScalar() is not null;
    }
}
