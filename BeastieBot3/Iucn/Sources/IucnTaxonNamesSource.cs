using System.Text.Json;
using Microsoft.Data.Sqlite;

// Gives each taxon's IucnTaxonNames from the IUCN API cache or the CSV export, whichever comes first
// in the order chosen, and from the other when the first has none for the taxon.
//
//   API cache   The taxon's own /api/v4/taxa record (taxa.root_sis_id). A subpopulation with no record
//               of its own takes its entry in subpopulation_taxa[] of the first record (in row order)
//               that lists it, as `site build-db` does. A taxon with a record counts as in the API
//               cache even when the record lists no names.
//   CSV export  The export_common_names and export_synonyms tables (IucnExportTaxonNames). A taxon
//               with no rows in either table counts as not in the export.
//
// With ApiFirst (the default) the export gives the names of the taxa the API cache has no record
// for: taxa new in a release until the API refresh reaches them. A record that is not valid JSON
// counts as not cached.

namespace BeastieBot3.Iucn.Sources;

internal sealed class IucnTaxonNamesSource : IDisposable {
    private readonly SqliteConnection? _apiCache;
    private readonly SqliteConnection? _export;
    private readonly IucnSourceOrder _order;
    private readonly bool _ownsConnections;
    private bool? _exportHasNames;

    /// Either connection may be null, and then gives nothing. The caller keeps ownership of both.
    public IucnTaxonNamesSource(SqliteConnection? apiCache, SqliteConnection? export, IucnSourceOrder order = IucnSourceOrder.ApiFirst)
        : this(apiCache, export, order, ownsConnections: false) {
    }

    private IucnTaxonNamesSource(SqliteConnection? apiCache, SqliteConnection? export, IucnSourceOrder order, bool ownsConnections) {
        _apiCache = apiCache;
        _export = export;
        _order = order;
        _ownsConnections = ownsConnections;
    }

    /// Opens the IUCN API cache and the CSV export database read-only. A path that is blank or names
    /// no file gives no connection; the source then reads only the other database.
    public static IucnTaxonNamesSource Open(string? apiCachePath, string? exportPath, IucnSourceOrder order = IucnSourceOrder.ApiFirst) =>
        new(OpenReadOnly(apiCachePath), OpenReadOnly(exportPath), order, ownsConnections: true);

    public bool HasApiCache => _apiCache is not null;
    public bool HasExport => _export is not null;

    public IucnSourceOrder Order => _order;

    /// True when the export connection has the name tables (`iucn import` since release 2026-2).
    public bool ExportHasNames => _exportHasNames ??= _export is not null && IucnExportTaxonNames.HasNameTables(_export);

    /// Cached taxon records that could not be read.
    public int UnreadableRecords { get; private set; }

    /// One taxon's names; null when neither source has the taxon.
    public IucnTaxonNames? Get(long taxonId, CancellationToken cancellationToken) {
        if (_order == IucnSourceOrder.ExportFirst) {
            return FromExportOne(taxonId, cancellationToken) ?? FromApiOne(taxonId, cancellationToken);
        }
        return FromApiOne(taxonId, cancellationToken) ?? FromExportOne(taxonId, cancellationToken);
    }

    /// The names of every taxon either source has, each taxon once. With ApiFirst the API cache's
    /// taxa come first, in row order, then the export's other taxa by taxon id; with ExportFirst the
    /// other way round.
    public IEnumerable<IucnTaxonNames> ReadAll(CancellationToken cancellationToken) {
        var given = new HashSet<long>();
        if (_order == IucnSourceOrder.ExportFirst) {
            foreach (var names in FromExportAll(given, cancellationToken)) yield return names;
            foreach (var names in FromApiAll(given, cancellationToken)) yield return names;
        } else {
            foreach (var names in FromApiAll(given, cancellationToken)) yield return names;
            foreach (var names in FromExportAll(given, cancellationToken)) yield return names;
        }
    }

    private IucnTaxonNames? FromExportOne(long taxonId, CancellationToken cancellationToken) =>
        ExportHasNames && IucnExportTaxonNames.Read(_export!, new HashSet<long> { taxonId }, cancellationToken).TryGetValue(taxonId, out var names)
            ? names
            : null;

    private IEnumerable<IucnTaxonNames> FromExportAll(HashSet<long> given, CancellationToken cancellationToken) {
        if (!ExportHasNames) yield break;
        foreach (var (taxonId, names) in IucnExportTaxonNames.Read(_export!, null, cancellationToken).OrderBy(p => p.Key)) {
            if (given.Add(taxonId)) yield return names;
        }
    }

    private IucnTaxonNames? FromApiOne(long taxonId, CancellationToken cancellationToken) {
        if (_apiCache is null) return null;
        cancellationToken.ThrowIfCancellationRequested();
        using (var own = _apiCache.CreateCommand()) {
            own.CommandText = "SELECT json FROM taxa WHERE root_sis_id = @id";
            own.Parameters.AddWithValue("@id", taxonId);
            using var row = own.ExecuteReader();
            if (row.Read()) {
                return Parse(row.GetFieldValue<byte[]>(0), root => Taxon(root) is { } taxon ? IucnApiTaxonNames.FromTaxon(taxonId, taxon) : null);
            }
        }
        using var listing = _apiCache.CreateCommand();
        listing.CommandText = """
            SELECT t.json FROM taxa_lookup l JOIN taxa t ON t.id = l.taxa_id
            WHERE l.sis_id = @id AND l.scope = 'subpopulation'
            ORDER BY t.id
            """;
        listing.Parameters.AddWithValue("@id", taxonId);
        using var reader = listing.ExecuteReader();
        while (reader.Read()) {
            var names = Parse(reader.GetFieldValue<byte[]>(0), root => SubpopulationEntries(root).Where(e => e.Id == taxonId)
                .Select(e => IucnApiTaxonNames.FromTaxon(taxonId, e.Entry)).FirstOrDefault());
            if (names is not null) return names;
        }
        return null;
    }

    private IEnumerable<IucnTaxonNames> FromApiAll(HashSet<long> given, CancellationToken cancellationToken) {
        if (_apiCache is null) yield break;
        var ownRecords = new HashSet<long>();
        using (var ids = _apiCache.CreateCommand()) {
            ids.CommandText = "SELECT root_sis_id FROM taxa";
            using var reader = ids.ExecuteReader();
            while (reader.Read()) ownRecords.Add(reader.GetInt64(0));
        }
        using var command = _apiCache.CreateCommand();
        command.CommandText = "SELECT root_sis_id, json FROM taxa ORDER BY id";
        command.CommandTimeout = 0;
        using var rows = command.ExecuteReader();
        while (rows.Read()) {
            cancellationToken.ThrowIfCancellationRequested();
            var rootSisId = rows.GetInt64(0);
            var found = Parse(rows.GetFieldValue<byte[]>(1), root => {
                var list = new List<IucnTaxonNames>();
                if (Taxon(root) is { } taxon && !given.Contains(rootSisId)) {
                    list.Add(IucnApiTaxonNames.FromTaxon(rootSisId, taxon));
                }
                foreach (var (id, entry) in SubpopulationEntries(root)) {
                    if (!ownRecords.Contains(id) && !given.Contains(id) && list.All(n => n.TaxonId != id)) {
                        list.Add(IucnApiTaxonNames.FromTaxon(id, entry));
                    }
                }
                return list;
            });
            if (found is null) continue;
            foreach (var names in found) {
                given.Add(names.TaxonId);
                yield return names;
            }
        }
    }

    private T? Parse<T>(byte[] json, Func<JsonElement, T?> read) where T : class {
        try {
            using var document = JsonDocument.Parse(json);
            return document.RootElement.ValueKind == JsonValueKind.Object ? read(document.RootElement) : Unreadable<T>();
        } catch (JsonException) {
            return Unreadable<T>();
        }
    }

    private T? Unreadable<T>() where T : class {
        UnreadableRecords++;
        return null;
    }

    public void Dispose() {
        if (!_ownsConnections) return;
        _apiCache?.Dispose();
        _export?.Dispose();
    }

    private static SqliteConnection? OpenReadOnly(string? path) {
        if (string.IsNullOrWhiteSpace(path) || !File.Exists(path)) return null;
        var connection = new SqliteConnection(new SqliteConnectionStringBuilder {
            DataSource = Path.GetFullPath(path),
            Mode = SqliteOpenMode.ReadOnly,
        }.ToString());
        connection.Open();
        return connection;
    }

    private static JsonElement? Taxon(JsonElement root) =>
        root.TryGetProperty("taxon", out var taxon) && taxon.ValueKind == JsonValueKind.Object ? taxon : null;

    private static long? LongValue(JsonElement value) => value.ValueKind switch {
        JsonValueKind.Number when value.TryGetInt64(out var n) => n,
        JsonValueKind.String when long.TryParse(value.GetString(), System.Globalization.NumberStyles.Integer,
            System.Globalization.CultureInfo.InvariantCulture, out var n) => n,
        _ => null,
    };

    private static IEnumerable<(long Id, JsonElement Entry)> SubpopulationEntries(JsonElement root) {
        if (Taxon(root) is not { } taxon || !taxon.TryGetProperty("subpopulation_taxa", out var list) || list.ValueKind != JsonValueKind.Array) {
            yield break;
        }
        foreach (var entry in list.EnumerateArray()) {
            if (entry.ValueKind == JsonValueKind.Object && entry.TryGetProperty("sis_id", out var id) && LongValue(id) is { } sisId) {
                yield return (sisId, entry);
            }
        }
    }
}
