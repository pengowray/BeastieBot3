using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.IO.Compression;
using System.Linq;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using CsvHelper;
using CsvHelper.Configuration;
using Microsoft.Data.Sqlite;
using Spectre.Console;
using BeastieBot3.Infrastructure;

// Core CSV import logic for IUCN Red List exports. Uses CsvHelper for parsing.
// Creates tables: taxonomy (scientific_name, kingdom, class, order, family, etc.),
// assessments (red_list_category, population_trend, etc.). Handles
// UTF-8/BOM encoding and normalizes whitespace. Called by IucnImportCommand.

namespace BeastieBot3.Iucn;

public sealed class IucnImporter {
    // A Red List release is "YYYY-N" with a plausible year and a 1-2 digit release number. The
    // lookaround boundaries keep the match off digit runs it doesn't own: ISO dates ("2025-10-24",
    // which would otherwise read as release 2025-10) and year ranges ("2019-2020").
    private static readonly Regex RedlistVersionRegex = new(@"(?<!\d)(?<version>(?:19|20)\d{2}-\d{1,2})(?![\d-])", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    // IUCN names each downloaded zip "redlist_species_data_<uuid>.zip", and the uuid's hex groups
    // can spell a plausible release ("...-2011-4abc-..."), so uuids are removed from the path before
    // looking for a version.
    private static readonly Regex UuidRegex = new(@"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}", RegexOptions.Compiled | RegexOptions.CultureInvariant);
    private readonly IAnsiConsole _console;
    private readonly SqliteConnection _connection;
    private readonly string _rootDir;
    private readonly bool _force;
    private readonly string _releaseVersionHint;

    // Since release 2026-2 the export names the HTML assessments file "assessment_with_html.csv".
    // Releases up to 2026-1 name it "assessments_with_html.csv". Both go into assessments_html.
    private static readonly Dictionary<string, string> EntryNameAliases = new(StringComparer.OrdinalIgnoreCase) {
        ["assessment_with_html.csv"] = "assessments_with_html.csv",
    };

    private readonly ZipEntrySpec[] _expectedEntries = new[] {
        new ZipEntrySpec("assessments.csv", "assessments"),
        new ZipEntrySpec("assessments_with_html.csv", "assessments_html"),
        new ZipEntrySpec("taxonomy.csv", "taxonomy"),
        new ZipEntrySpec("taxonomy_with_html.csv", "taxonomy_html"),
    };

    // The other CSV files of an export zip, each read into a table named export_<file>. A zip may
    // lack any of them: the downloads of releases up to 2026-1 had only the four files above.
    // Several rows can belong to one assessment or taxon, so these tables have no unique id.
    private static readonly ZipEntrySpec[] OptionalEntries = new[] {
        "all_other_fields", "common_names", "conservation_needed", "countries", "credits", "dois",
        "fao", "habitats", "lme", "plant_specific", "references", "research_needed",
        "simple_summary", "synonyms", "threats", "usetrade",
    }.Select(name => new ZipEntrySpec(name + ".csv", "export_" + name)).ToArray();

    // IUCN repeats a taxon's rows in these files once for each of the taxon's assessments in the
    // download (24,753 of the 177,172 synonym rows of the 2026-2 species download). A row that is
    // the same in every column as a row already in the table is skipped.
    private static readonly HashSet<string> TablesWithRepeatedRows = new(StringComparer.OrdinalIgnoreCase) {
        "export_synonyms", "export_common_names", "export_plant_specific",
    };

    public IucnImporter(IAnsiConsole console, SqliteConnection connection, string rootDir, bool force, string? releaseVersionHint = null) {
        _console = console;
        _connection = connection;
        _rootDir = Path.GetFullPath(rootDir);
        _force = force;
        // The per-zip path often lacks the YYYY-N version (it lives on the CSV directory name);
        // the command passes that directory-derived hint so recorded redlist_version — and the
        // one-release-per-DB gate below — stay meaningful even for version-less zip filenames.
        _releaseVersionHint = string.IsNullOrWhiteSpace(releaseVersionHint) ? "unknown" : releaseVersionHint;
        EnsureImportMetadataTable();
    }

    public void ProcessZip(string zipPath, CancellationToken cancellationToken) {
        cancellationToken.ThrowIfCancellationRequested();

        var fullZipPath = Path.GetFullPath(zipPath);
        var relativeName = ToRelative(fullZipPath);
        var perZipVersion = ExtractRedlistVersionFromPath(relativeName);
        var redlistVersion = string.Equals(perZipVersion, "unknown", StringComparison.OrdinalIgnoreCase)
            ? _releaseVersionHint
            : perZipVersion;

        // One release per database file. Importing a different release into a DB that already holds
        // one accumulates rows and silently double-counts every COUNT(*)/DISTINCT redlist_version
        // consumer downstream. Refuse a cross-release import (or, under --force, wipe and rebuild).
        var conflict = FindReleaseConflict(GetCompletedReleaseVersions(), redlistVersion);

        if (_force) {
            if (conflict is not null) {
                _console.MarkupLine(
                    $"[yellow]--force:[/] database already holds release [bold]{Markup.Escape(conflict)}[/]; wiping it to rebuild as [bold]{Markup.Escape(redlistVersion)}[/].");
                WipeAllImports();
            } else {
                DeleteExistingImports(relativeName);
            }
        } else {
            // Cross-release conflict takes precedence over the per-filename idempotency skip: a new
            // release packaged under a reused zip filename (e.g. always "redlist_export.zip") must be
            // refused, not silently skipped as "already imported".
            if (conflict is not null) {
                throw new InvalidOperationException(
                    $"Refusing to import release '{redlistVersion}' into a database that already contains release '{conflict}'. " +
                    "Each IUCN release belongs in its own database file (e.g. IUCN_" + redlistVersion + ".sqlite): point " +
                    "Datastore:IUCN_sqlite_from_cvs at a new file, or pass --force to wipe this database and rebuild it from the current CSV directory.");
            }
            var existing = GetLatestImport(relativeName);
            if (existing is { Completed: true }) {
                AddMissingOptionalTables(existing.Id, fullZipPath, relativeName, cancellationToken);
                return;
            }
        }

        var startedAt = DateTimeOffset.UtcNow;
        var importId = InsertImportMetadata(relativeName, redlistVersion, startedAt);

        try {
            using var archive = ZipFile.OpenRead(fullZipPath);
            var entryLookup = BuildEntryLookup(archive);
            WriteZipSummary(relativeName, entryLookup);

            using var transaction = _connection.BeginTransaction();
            foreach (var spec in _expectedEntries) {
                cancellationToken.ThrowIfCancellationRequested();
                if (!entryLookup.TryGetValue(spec.EntryName, out var entry)) {
                    // A missing file used to be skipped, which left its table without this zip's rows.
                    throw new InvalidDataException(
                        $"{relativeName} has no {spec.EntryName}. An IUCN export zip must contain " +
                        string.Join(", ", _expectedEntries.Select(e => e.EntryName)) + ".");
                }

                ImportCsv(importId, spec, entry!, transaction, cancellationToken);
            }
            foreach (var spec in OptionalEntries) {
                cancellationToken.ThrowIfCancellationRequested();
                if (entryLookup.TryGetValue(spec.EntryName, out var entry)) {
                    ImportCsv(importId, spec, entry!, transaction, cancellationToken);
                }
            }
            transaction.Commit();

            EnsureViews();

            UpdateImportCompleted(importId, DateTimeOffset.UtcNow);
        } catch {
            _console.MarkupLine($"[red]Import aborted for[/] {relativeName}; removing the dangling import_metadata entry.");
            // Best-effort cleanup — never mask the original failure.
            try { DeleteImportMetadataRow(importId); } catch { /* keep the original exception */ }
            throw;
        }
    }

    private record struct ZipEntrySpec(string EntryName, string TableName);

    // For a zip whose four main files are already imported: reads each optional file that has no
    // rows from this zip yet, under the zip's existing import id. Nothing already imported changes.
    // An optional file with no data rows is read again on every run, which adds nothing.
    private void AddMissingOptionalTables(long importId, string fullZipPath, string relativeName, CancellationToken cancellationToken) {
        using var archive = ZipFile.OpenRead(fullZipPath);
        var entryLookup = BuildEntryLookup(archive);
        var missing = OptionalEntries
            .Where(spec => entryLookup.ContainsKey(spec.EntryName) && !HasRowsFromImport(spec.TableName, importId))
            .ToList();
        if (missing.Count == 0) {
            _console.MarkupLine($"[yellow]Skipping already imported zip:[/] {relativeName}");
            return;
        }

        _console.MarkupLine($"[blue]ZIP[/] {relativeName} is already imported. Adding {missing.Count} more of its csv files.");
        foreach (var spec in missing) {
            cancellationToken.ThrowIfCancellationRequested();
            // One transaction per file, so that other programs reading the database wait less.
            using var transaction = _connection.BeginTransaction();
            ImportCsv(importId, spec, entryLookup[spec.EntryName]!, transaction, cancellationToken);
            transaction.Commit();
        }
    }

    private bool HasRowsFromImport(string tableName, long importId) {
        if (DelimitedTableImporter.GetTableColumns(_connection, tableName) is null) {
            return false;
        }
        using var cmd = _connection.CreateCommand();
        cmd.CommandText = $"SELECT EXISTS (SELECT 1 FROM {QuoteIdentifier(tableName)} WHERE import_id = @id);";
        cmd.Parameters.AddWithValue("@id", importId);
        return (long)(cmd.ExecuteScalar() ?? 0L) != 0;
    }

    private sealed class ImportInfo {
        public required long Id { get; init; }
        public required bool Completed { get; init; }
    }

    private void EnsureImportMetadataTable() {
        using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"CREATE TABLE IF NOT EXISTS import_metadata (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    filename TEXT NOT NULL,
    redlist_version TEXT NOT NULL,
    started_at TEXT NOT NULL,
    ended_at TEXT
);";
        cmd.ExecuteNonQuery();

        using var idxCmd = _connection.CreateCommand();
        idxCmd.CommandText = "CREATE INDEX IF NOT EXISTS idx_import_metadata_filename ON import_metadata(filename);";
        idxCmd.ExecuteNonQuery();
    }

    private void DeleteExistingImports(string filename) {
        var toDelete = new List<long>();
        using (var select = _connection.CreateCommand()) {
            select.CommandText = "SELECT id FROM import_metadata WHERE filename = @filename;";
            select.Parameters.AddWithValue("@filename", filename);
            using var reader = select.ExecuteReader();
            while (reader.Read()) {
                toDelete.Add(reader.GetInt64(0));
            }
        }

        if (toDelete.Count == 0) {
            return;
        }

        foreach (var id in toDelete) {
            using var delete = _connection.CreateCommand();
            delete.CommandText = "DELETE FROM import_metadata WHERE id = @id;";
            delete.Parameters.AddWithValue("@id", id);
            delete.ExecuteNonQuery();
        }

        if (toDelete.Count > 0) {
            _console.MarkupLine($"[grey]Removed {toDelete.Count} previous import metadata entries for[/] {filename}.");
        }
    }

    // Distinct redlist_version values across COMPLETED imports — i.e. "which release(s) does this DB
    // actually hold". Open/aborted entries are ignored so a crashed run doesn't block a clean retry.
    private List<string> GetCompletedReleaseVersions() {
        var versions = new List<string>();
        using var cmd = _connection.CreateCommand();
        cmd.CommandText = "SELECT DISTINCT redlist_version FROM import_metadata WHERE ended_at IS NOT NULL;";
        using var reader = cmd.ExecuteReader();
        while (reader.Read()) {
            if (!reader.IsDBNull(0)) {
                versions.Add(reader.GetString(0));
            }
        }
        return versions;
    }

    // Pure decision for the one-release-per-DB gate: returns the first already-present release version
    // that differs from <paramref name="incomingVersion"/>, or null when the incoming release is
    // compatible (same version, or the DB is empty). "unknown" only matches "unknown".
    internal static string? FindReleaseConflict(IEnumerable<string> completedVersions, string incomingVersion) {
        foreach (var existing in completedVersions) {
            if (!string.Equals(existing, incomingVersion, StringComparison.OrdinalIgnoreCase)) {
                return existing;
            }
        }
        return null;
    }

    // Full rebuild: drop every import_metadata row; the data tables' ON DELETE CASCADE foreign key on
    // import_id clears their rows too (requires PRAGMA foreign_keys=ON, which the command sets).
    private void WipeAllImports() {
        using var cmd = _connection.CreateCommand();
        cmd.CommandText = "DELETE FROM import_metadata;";
        cmd.ExecuteNonQuery();
    }

    private ImportInfo? GetLatestImport(string filename) {
        using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"SELECT id, ended_at FROM import_metadata
WHERE filename = @filename
ORDER BY started_at DESC
LIMIT 1;";
        cmd.Parameters.AddWithValue("@filename", filename);
        using var reader = cmd.ExecuteReader();
        if (!reader.Read()) {
            return null;
        }

        var endedAtIndex = reader.GetOrdinal("ended_at");
        var isEnded = !reader.IsDBNull(endedAtIndex);
        return new ImportInfo {
            Id = reader.GetInt64(0),
            Completed = isEnded
        };
    }

    private long InsertImportMetadata(string filename, string redlistVersion, DateTimeOffset startedAt) {
        using var cmd = _connection.CreateCommand();
        cmd.CommandText = @"INSERT INTO import_metadata (filename, redlist_version, started_at)
VALUES (@filename, @version, @started);";
        cmd.Parameters.AddWithValue("@filename", filename);
        cmd.Parameters.AddWithValue("@version", redlistVersion);
        cmd.Parameters.AddWithValue("@started", startedAt.ToString("O", CultureInfo.InvariantCulture));
        cmd.ExecuteNonQuery();

        using var idCmd = _connection.CreateCommand();
        idCmd.CommandText = "SELECT last_insert_rowid();";
        var id = (long)(idCmd.ExecuteScalar() ?? throw new InvalidOperationException("Failed to retrieve import_metadata id."));
        return id;
    }

    private void UpdateImportCompleted(long importId, DateTimeOffset completedAt) {
        using var cmd = _connection.CreateCommand();
        cmd.CommandText = "UPDATE import_metadata SET ended_at = @ended WHERE id = @id;";
        cmd.Parameters.AddWithValue("@id", importId);
        cmd.Parameters.AddWithValue("@ended", completedAt.ToString("O", CultureInfo.InvariantCulture));
        cmd.ExecuteNonQuery();
    }

    // Removes the metadata row for a failed import. The row was inserted before (and outside)
    // the data transaction, so the rolled-back data leaves it dangling with ended_at NULL —
    // pure noise. Deleting it keeps the metadata honest.
    private void DeleteImportMetadataRow(long importId) {
        using var cmd = _connection.CreateCommand();
        cmd.CommandText = "DELETE FROM import_metadata WHERE id = @id;";
        cmd.Parameters.AddWithValue("@id", importId);
        cmd.ExecuteNonQuery();
    }

    private Dictionary<string, ZipArchiveEntry?> BuildEntryLookup(ZipArchive archive) {
        var comparer = StringComparer.OrdinalIgnoreCase;
        var dict = new Dictionary<string, ZipArchiveEntry?>(comparer);
        foreach (var entry in archive.Entries) {
            var name = Path.GetFileName(entry.FullName);
            if (string.IsNullOrWhiteSpace(name)) continue;
            if (EntryNameAliases.TryGetValue(name, out var canonical)) name = canonical;
            if (!_expectedEntries.Concat(OptionalEntries).Any(spec => comparer.Equals(spec.EntryName, name))) continue;
            if (!dict.ContainsKey(name)) {
                dict[name] = entry;
            }
        }
        return dict;
    }

    private void WriteZipSummary(string relativeName, IReadOnlyDictionary<string, ZipArchiveEntry?> entryLookup) {
        var found = _expectedEntries.Count(spec => entryLookup.ContainsKey(spec.EntryName));
        var parts = _expectedEntries.Select(spec => {
            var status = entryLookup.ContainsKey(spec.EntryName) ? "[green]found[/]" : "[red]missing[/]";
            return $"{spec.EntryName}: {status}";
        });
        var optional = OptionalEntries.Count(spec => entryLookup.ContainsKey(spec.EntryName));
        _console.MarkupLine($"[blue]ZIP[/] {relativeName} -> {found}/{_expectedEntries.Length} csv files ({string.Join(", ", parts)}), and {optional} of the {OptionalEntries.Length} optional csv files");
    }

    private void ImportCsv(long importId, ZipEntrySpec spec, ZipArchiveEntry entry, SqliteTransaction transaction, CancellationToken cancellationToken) {
        using var stream = entry.Open();
        using var reader = new StreamReader(stream, Encoding.UTF8, true);
        // Don't throw on malformed/ragged rows (a single bad row shouldn't abort a release
        // import), but count them so silent data loss is visible in the per-table summary.
        var badDataCount = 0;
        var missingFieldCount = 0;
        var config = new CsvConfiguration(CultureInfo.InvariantCulture) {
            BadDataFound = _ => badDataCount++,
            MissingFieldFound = _ => missingFieldCount++,
            DetectColumnCountChanges = false,
            TrimOptions = TrimOptions.None,
        };

        using var csv = new CsvReader(reader, config);
        if (!csv.Read()) {
            _console.MarkupLine($"[yellow]{spec.EntryName} in zip is empty; skipping.[/]");
            return;
        }

        csv.ReadHeader();
        var headerRecord = csv.HeaderRecord ?? Array.Empty<string>();
        var headers = headerRecord.ToList();

        // IUCN destination columns: map header names (internalTaxonId -> taxonId) and resolve types
        // (taxonId/assessmentId -> INTEGER NOT NULL, else TEXT), preserving CSV column order.
        var columns = headers
            .Select(h => { var name = MapColumnName(h); return new DelimitedColumn(name, GetColumnType(name)); })
            .ToList();

        var tableColumns = DelimitedTableImporter.EnsureTable(
            _connection, spec.TableName, columns,
            indexImportIdColumn: true, requireImportIdOnExisting: true);
        EnsureIndexes(spec.TableName, tableColumns, columns);

        var (insertedCount, duplicateCount) = DelimitedTableImporter.BulkInsert(
            _connection, transaction, spec.TableName, columns, importId,
            () => csv.Read(), i => csv.GetField(i),
            insertOrIgnore: true, prepare: false, cancellationToken);

        _console.MarkupLine($"    {spec.TableName}: inserted {insertedCount:N0} rows (skipped {duplicateCount:N0} duplicates).");
        if (badDataCount > 0 || missingFieldCount > 0) {
            _console.MarkupLine($"    [yellow]{spec.TableName}: tolerated {badDataCount:N0} malformed field(s) and {missingFieldCount:N0} missing field(s) — inspect the source if unexpected.[/]");
        }
    }

    private void EnsureIndexes(string tableName, HashSet<string> columns, IReadOnlyList<DelimitedColumn> csvColumns) {
        bool HasColumn(string name) => columns.Contains(name);
        switch (tableName.ToLowerInvariant()) {
            case "assessments":
            case "assessments_html":
                if (HasColumn("taxonId")) {
                    CreateIndex(tableName, "taxonId", "taxonId");
                }
                if (HasColumn("assessmentId")) {
                    CreateIndex(tableName, "assessmentId", "assessmentId");
                    CreateIndex(tableName, "uniq_assessmentId", true, "assessmentId");
                }
                if (HasColumn("scientificName")) {
                    CreateIndex(tableName, "scientificName", "scientificName");
                }
                // redlistCategory is equality-filtered by every status-scoped count/list/chart
                // query; mirror the projection store's idx_proj_assessments_category so the CSV
                // import path gets the same sargable lookup. (scopes is intentionally NOT indexed:
                // the canonical predicate uses scopes LIKE '%Global%', which no index can serve.)
                if (HasColumn("redlistCategory")) {
                    CreateIndex(tableName, "redlistCategory", "redlistCategory");
                }
                break;
            case "taxonomy":
            case "taxonomy_html":
                if (HasColumn("taxonId")) {
                    CreateIndex(tableName, "taxonId", "taxonId");
                    CreateIndex(tableName, "uniq_taxonId", true, "taxonId");
                }
                if (HasColumn("scientificName")) {
                    CreateIndex(tableName, "scientificName", "scientificName");
                }

                var hierarchyColumns = new[] { "kingdomName", "phylumName", "className", "orderName", "familyName", "genusName", "speciesName" };
                if (hierarchyColumns.All(HasColumn)) {
                    CreateIndex(tableName, "hierarchy", hierarchyColumns);
                }
                break;
            default:
                // The export_ tables.
                if (HasColumn("taxonId")) {
                    CreateIndex(tableName, "taxonId", "taxonId");
                }
                if (HasColumn("assessmentId")) {
                    CreateIndex(tableName, "assessmentId", "assessmentId");
                }
                if (TablesWithRepeatedRows.Contains(tableName)) {
                    CreateWholeRowUniqueIndex(tableName, csvColumns);
                }
                break;
        }
    }

    // A unique index over every CSV column, so that INSERT OR IGNORE skips a row that repeats one
    // already in the table. An empty field is stored as NULL, and a unique index treats two NULLs
    // as different values, so each column is indexed as COALESCE(column, '').
    private void CreateWholeRowUniqueIndex(string tableName, IReadOnlyList<DelimitedColumn> csvColumns) {
        var indexName = $"idx_{SanitizeIdentifierPart(tableName)}_uniq_row";
        var expressions = csvColumns.Select(c => $"COALESCE({QuoteIdentifier(c.Name)}, '')");
        using var cmd = _connection.CreateCommand();
        cmd.CommandText = $"CREATE UNIQUE INDEX IF NOT EXISTS {QuoteIdentifier(indexName)} ON {QuoteIdentifier(tableName)}({string.Join(", ", expressions)});";
        cmd.ExecuteNonQuery();
    }

    private void CreateIndex(string tableName, string suffix, params string[] columnNames) =>
        CreateIndex(tableName, suffix, unique: false, columnNames);

    private void CreateIndex(string tableName, string suffix, bool unique, params string[] columnNames) {
        if (columnNames.Length == 0) {
            return;
        }

        var sanitizedSuffix = SanitizeIdentifierPart(suffix);
        var indexName = $"idx_{SanitizeIdentifierPart(tableName)}_{sanitizedSuffix}";
        using var cmd = _connection.CreateCommand();
        var uniqueClause = unique ? "UNIQUE " : string.Empty;
        cmd.CommandText = $"CREATE {uniqueClause}INDEX IF NOT EXISTS {QuoteIdentifier(indexName)} ON {QuoteIdentifier(tableName)}({string.Join(", ", columnNames.Select(QuoteIdentifier))});";
        cmd.ExecuteNonQuery();
    }

    private static string SanitizeIdentifierPart(string value) {
        var builder = new StringBuilder(value.Length);
        foreach (var ch in value) {
            builder.Append(char.IsLetterOrDigit(ch) ? ch : '_');
        }
        return builder.Length > 0 ? builder.ToString() : "part";
    }

    private void EnsureViews() {
        // The join view definition (and its collision-aliasing) lives in the shared
        // IucnViewBuilder so the CSV importer and the API-cache projection can never
        // produce divergent column sets.
        if (DelimitedTableImporter.GetTableColumns(_connection, "assessments") is not null && DelimitedTableImporter.GetTableColumns(_connection, "taxonomy") is not null) {
            IucnViewBuilder.RecreateJoinView(_connection, "view_assessments_taxonomy", "assessments", "taxonomy");
        }

        if (DelimitedTableImporter.GetTableColumns(_connection, "assessments_html") is not null && DelimitedTableImporter.GetTableColumns(_connection, "taxonomy_html") is not null) {
            IucnViewBuilder.RecreateJoinView(_connection, "view_assessments_html_taxonomy_html", "assessments_html", "taxonomy_html");
        }
    }

    private static string MapColumnName(string csvColumn) =>
        csvColumn switch {
            "internalTaxonId" => "taxonId",
            _ => csvColumn
        };

    private static string GetColumnType(string columnName) =>
        columnName switch {
            "taxonId" => "INTEGER NOT NULL",
            "assessmentId" => "INTEGER NOT NULL",
            _ => "TEXT"
        };

    private static string QuoteIdentifier(string identifier) {
        return "\"" + identifier.Replace("\"", "\"\"") + "\"";
    }

    private string ToRelative(string fullPath) {
        try {
            var relative = Path.GetRelativePath(_rootDir, fullPath);
            return string.IsNullOrWhiteSpace(relative) ? Path.GetFileName(fullPath) : relative.Replace('\\', '/');
        } catch {
            return Path.GetFileName(fullPath);
        }
    }

    internal static string ExtractRedlistVersionFromPath(string path) {
        if (string.IsNullOrWhiteSpace(path)) {
            return "unknown";
        }

        // Replace a uuid with a space, not nothing, so digits either side of it can't join up into
        // a version that was never in the path.
        var normalized = UuidRegex.Replace(path.Replace('\\', '/'), " ");
        var segments = normalized.Split('/', StringSplitOptions.RemoveEmptyEntries);
        foreach (var segment in segments) {
            var match = RedlistVersionRegex.Match(segment);
            if (match.Success) {
                return match.Groups["version"].Value;
            }
        }

        var fallback = RedlistVersionRegex.Match(normalized);
        return fallback.Success ? fallback.Groups["version"].Value : "unknown";
    }
}
