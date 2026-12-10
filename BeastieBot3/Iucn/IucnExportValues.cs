using System;
using System.Collections.Generic;
using System.Linq;
using Microsoft.Data.Sqlite;
using BeastieBot3.WikipediaLists;

// Rewrites the values the 2026-2 CSV export changed back to the values of the exports up to 2026-1,
// which every reader of the assessments and assessments_html tables expects (category names in SQL
// filters, lower-case flags in `= 'true'`) and which the API projection also writes:
//
//   redlistCategory            "NT" -> "Near Threatened", "LR/nt" -> "Lower Risk/near threatened"
//   possiblyExtinct,
//   possiblyExtinctInTheWild   "True" -> "true", "False" -> "false"
//   phylumName, className,
//   orderName, familyName      "NOTASSIGNED" -> "NOT ASSIGNED", "INCERTAESEDIS" -> "INCERTAE SEDIS"
//                              (taxonomy and taxonomy_html; simple_summary.csv and the API keep the
//                              space, and IucnNotAssignedRules compares the spaced text)
//
// `iucn import` runs it after every import, so it also converts a database imported before this
// step existed. It changes only rows whose value differs, so a second run changes nothing. A category
// that is neither a known name nor a known code stays as written and is reported. Lists (scopes,
// systems, realm), which 2026-2 writes comma-separated and sorted A to Z, are left as written: their
// readers split on both "," and "&" (scopes) or search with LIKE (systems), and IUCN's earlier order
// cannot be restored. The export_ tables are left as written.

namespace BeastieBot3.Iucn;

internal static class IucnExportValues {
    private static readonly string[] Tables = { "assessments", "assessments_html" };
    private static readonly string[] FlagColumns = { "possiblyExtinct", "possiblyExtinctInTheWild" };
    private static readonly string[] TaxonomyTables = { "taxonomy", "taxonomy_html" };
    private static readonly string[] RankColumns = { "phylumName", "className", "orderName", "familyName" };
    private static readonly (string Written, string Stored)[] RankPlaceholders = {
        ("NOTASSIGNED", "NOT ASSIGNED"),
        ("INCERTAESEDIS", "INCERTAE SEDIS"),
    };

    internal sealed record Result(int CategoriesChanged, int FlagsChanged, IReadOnlyList<string> UnknownCategories, int RanksChanged = 0);

    /// Converts the values in both assessment tables, inside the given transaction (or none).
    public static Result Normalise(SqliteConnection connection, SqliteTransaction? transaction = null) {
        var codes = CategoryNamesByCode();
        var categories = 0;
        var flags = 0;
        var unknown = new SortedSet<string>(StringComparer.Ordinal);
        foreach (var table in Tables.Where(t => HasColumns(connection, transaction, t, "redlistCategory"))) {
            using (var command = connection.CreateCommand()) {
                command.Transaction = transaction;
                var cases = new List<string>();
                var list = new List<string>();
                var i = 0;
                foreach (var (code, name) in codes) {
                    command.Parameters.AddWithValue($"@c{i}", code);
                    command.Parameters.AddWithValue($"@n{i}", name);
                    cases.Add($"WHEN @c{i} THEN @n{i}");
                    list.Add($"@c{i}");
                    i++;
                }
                command.CommandText = $"UPDATE {table} SET redlistCategory = CASE redlistCategory {string.Join(" ", cases)} END " +
                    $"WHERE redlistCategory IN ({string.Join(", ", list)})";
                command.CommandTimeout = 0;
                categories += command.ExecuteNonQuery();
            }
            foreach (var column in FlagColumns.Where(c => HasColumns(connection, transaction, table, c))) {
                using var command = connection.CreateCommand();
                command.Transaction = transaction;
                command.CommandText = $"UPDATE {table} SET {column} = lower({column}) WHERE {column} IN ('True', 'False', 'TRUE', 'FALSE')";
                command.CommandTimeout = 0;
                flags += command.ExecuteNonQuery();
            }
            using (var command = connection.CreateCommand()) {
                command.Transaction = transaction;
                command.CommandText = $"SELECT DISTINCT redlistCategory FROM {table} WHERE redlistCategory IS NOT NULL AND redlistCategory <> ''";
                using var reader = command.ExecuteReader();
                var names = codes.Select(c => c.Name).ToHashSet(StringComparer.Ordinal);
                while (reader.Read()) {
                    var value = reader.GetString(0);
                    if (!names.Contains(value)) unknown.Add(value);
                }
            }
        }
        var ranks = 0;
        foreach (var table in TaxonomyTables) {
            foreach (var column in RankColumns.Where(c => HasColumns(connection, transaction, table, c))) {
                foreach (var (written, stored) in RankPlaceholders) {
                    using var command = connection.CreateCommand();
                    command.Transaction = transaction;
                    command.CommandText = $"UPDATE {table} SET {column} = @stored WHERE {column} = @written";
                    command.Parameters.AddWithValue("@stored", stored);
                    command.Parameters.AddWithValue("@written", written);
                    command.CommandTimeout = 0;
                    ranks += command.ExecuteNonQuery();
                }
            }
        }
        return new Result(categories, flags, unknown.ToList(), ranks);
    }

    // The export's codes with the names of the exports up to 2026-1 (IucnRedlistStatus). The
    // possibly-extinct variants ("CR(PE)") are not export codes: the export gives CR and the flag.
    private static List<(string Code, string Name)> CategoryNamesByCode() =>
        IucnRedlistStatus.ExportCategoryCodes
            .Select(code => (code, IucnRedlistStatus.CategoryName(code)))
            .ToList();

    private static bool HasColumns(SqliteConnection connection, SqliteTransaction? transaction, string table, string column) {
        using var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = "SELECT 1 FROM pragma_table_info(@table) WHERE name = @column";
        command.Parameters.AddWithValue("@table", table);
        command.Parameters.AddWithValue("@column", column);
        return command.ExecuteScalar() is not null;
    }
}
