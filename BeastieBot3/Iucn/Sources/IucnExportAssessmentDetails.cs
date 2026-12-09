using System.Globalization;
using Microsoft.Data.Sqlite;

// Reads the assessments of the Red List website's CSV export (the IUCN SQLite database `iucn import`
// writes) into IucnAssessmentDetail records. Tables read:
//
//   assessments_html         scientificName, yearPublished, criteriaVersion, populationTrend, scopes
//                            (the table site build-db reads; else assessments)
//   taxonomy_html            subpopulationName, taxonomicNotes (HTML, like the API's)
//   export_credits           type, full (else text), value: one row per credits block, in file order
//   export_countries         code, name, origin, presence
//   export_all_other_fields  PopulationSize.range, GenerationLength.range
//   export_dois              doi
//   import_metadata          started_at of the import a row came from: RetrievedAtUtc
//
// The export_ tables exist only in databases imported since 2026-2 (HasExportTables). Without them
// a record has no credits, countries, DOI, population size or generation length.
//
// The export joins a block's value[] entries with " | " ("Aliza le Roux (University of the Free
// State-Qwaqwa) | Jan Kamler"), so an entry that itself contains " | " is split in two; the API keeps
// them apart. The order column lists person ids, but not one per entry, and is not read.

namespace BeastieBot3.Iucn.Sources;

internal static class IucnExportAssessmentDetails {
    private const string ValueSeparator = " | ";

    /// True when the database has the export_ tables (`iucn import` since 2026-2).
    public static bool HasExportTables(SqliteConnection csv) => TableExists(csv, "export_credits");

    /// The details of the given assessments (every assessment in the export when assessmentIds is
    /// null), by assessment id. An id the export does not have is left out.
    public static Dictionary<long, IucnAssessmentDetail> Read(SqliteConnection csv, IReadOnlySet<long>? assessmentIds,
        CancellationToken cancellationToken) {
        bool Wanted(long id) => assessmentIds is null || assessmentIds.Contains(id);
        var imported = ImportDates(csv);
        var taxonomy = Taxonomy(csv);
        // An export whose notes column is empty for every taxon does not say whether there are any.
        var notesKnown = taxonomy.Values.Any(t => t.TaxonomicNotes is not null);

        var rows = new Dictionary<long, Row>();
        var assessmentsTable = TableExists(csv, "assessments_html") ? "assessments_html" : "assessments";
        using (var command = csv.CreateCommand()) {
            command.CommandText = $"""
                SELECT assessmentId, taxonId, import_id, scientificName, yearPublished, criteriaVersion, populationTrend, scopes
                FROM {assessmentsTable}
                """;
            using var reader = command.ExecuteReader();
            while (reader.Read()) {
                cancellationToken.ThrowIfCancellationRequested();
                var id = reader.GetInt64(0);
                if (!Wanted(id)) continue;
                rows[id] = new Row {
                    AssessmentId = id,
                    TaxonId = reader.GetInt64(1),
                    Retrieved = reader.IsDBNull(2) ? null : imported.GetValueOrDefault(reader.GetInt64(2)),
                    ScientificName = Text(reader, 3),
                    YearPublished = Text(reader, 4),
                    CriteriaVersion = Text(reader, 5),
                    PopulationTrend = Text(reader, 6),
                    Scopes = SiteBuild.SiteBuildRules.CsvRegions(Text(reader, 7)),
                };
            }
        }

        if (HasExportTables(csv)) {
            ReadEach(csv, "SELECT assessmentId, type, full, text, value FROM export_credits ORDER BY rowid", rows, cancellationToken,
                (row, reader) => row.Credits.Add(new IucnCredit(IucnCreditTypes.FromExport(Text(reader, 1) ?? ""),
                    Text(reader, 2) ?? Text(reader, 3), SplitValues(Text(reader, 4)))));
            ReadEach(csv, "SELECT assessmentId, code, name, origin, presence FROM export_countries ORDER BY rowid", rows, cancellationToken,
                (row, reader) => row.Locations.Add(new IucnLocation(Text(reader, 1), Text(reader, 2), Text(reader, 3), Text(reader, 4), IsEndemic: false)));
            if (TableExists(csv, "export_all_other_fields")) {
                ReadEach(csv, """SELECT assessmentId, "PopulationSize.range", "GenerationLength.range" FROM export_all_other_fields""",
                    rows, cancellationToken, (row, reader) => {
                        row.PopulationSize ??= Text(reader, 1);
                        row.GenerationLength ??= Text(reader, 2);
                    });
            }
            if (TableExists(csv, "export_dois")) {
                ReadEach(csv, "SELECT assessmentId, doi FROM export_dois", rows, cancellationToken,
                    (row, reader) => row.Doi ??= Text(reader, 1));
            }
        }

        var details = new Dictionary<long, IucnAssessmentDetail>(rows.Count);
        foreach (var row in rows.Values) {
            taxonomy.TryGetValue(row.TaxonId, out var taxon);
            details[row.AssessmentId] = new IucnAssessmentDetail {
                AssessmentId = row.AssessmentId,
                TaxonId = row.TaxonId,
                Source = IucnDetailSource.CsvExport,
                RetrievedAtUtc = row.Retrieved,
                ScientificName = row.ScientificName,
                SubpopulationName = taxon.SubpopulationName,
                YearPublished = row.YearPublished,
                Doi = row.Doi,
                ScopeDescriptions = row.Scopes,
                Credits = row.Credits,
                Locations = row.Locations,
                PopulationTrend = row.PopulationTrend,
                CriteriaVersion = row.CriteriaVersion,
                PopulationSize = row.PopulationSize,
                GenerationLength = row.GenerationLength,
                TaxonomicNotes = taxon.TaxonomicNotes,
                TaxonomicNotesKnown = notesKnown,
            };
        }
        return details;
    }

    /// The export's DOI of each given assessment that has one.
    public static Dictionary<long, string> ReadDois(SqliteConnection csv, IReadOnlySet<long> assessmentIds, CancellationToken cancellationToken) {
        var dois = new Dictionary<long, string>();
        if (!TableExists(csv, "export_dois")) return dois;
        using var command = csv.CreateCommand();
        command.CommandText = "SELECT assessmentId, doi FROM export_dois";
        using var reader = command.ExecuteReader();
        while (reader.Read()) {
            cancellationToken.ThrowIfCancellationRequested();
            if (reader.IsDBNull(0) || !long.TryParse(reader.GetValue(0).ToString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var id)
                || !assessmentIds.Contains(id) || Text(reader, 1) is not { } doi) {
                continue;
            }
            dois.TryAdd(id, doi);
        }
        return dois;
    }

    /// The value column as value[] entries: split at " | "; an empty column is an empty value[].
    internal static IReadOnlyList<string?> SplitValues(string? text) =>
        string.IsNullOrWhiteSpace(text) ? [] : text.Split(ValueSeparator).Select(v => (string?)v).ToList();

    private sealed class Row {
        public long AssessmentId;
        public long TaxonId;
        public DateTime? Retrieved;
        public string? ScientificName;
        public string? YearPublished;
        public string? CriteriaVersion;
        public string? PopulationTrend;
        public IReadOnlyList<string> Scopes = [];
        public string? PopulationSize;
        public string? GenerationLength;
        public string? Doi;
        public readonly List<IucnCredit> Credits = [];
        public readonly List<IucnLocation> Locations = [];
    }

    private static void ReadEach(SqliteConnection csv, string sql, Dictionary<long, Row> rows, CancellationToken cancellationToken,
        Action<Row, SqliteDataReader> add) {
        using var command = csv.CreateCommand();
        command.CommandText = sql;
        command.CommandTimeout = 0;
        using var reader = command.ExecuteReader();
        while (reader.Read()) {
            cancellationToken.ThrowIfCancellationRequested();
            if (reader.IsDBNull(0) || !long.TryParse(reader.GetValue(0).ToString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var id)
                || !rows.TryGetValue(id, out var row)) {
                continue;
            }
            add(row, reader);
        }
    }

    private static Dictionary<long, (string? SubpopulationName, string? TaxonomicNotes)> Taxonomy(SqliteConnection csv) {
        var table = TableExists(csv, "taxonomy_html") ? "taxonomy_html" : "taxonomy";
        var taxa = new Dictionary<long, (string?, string?)>();
        if (!TableExists(csv, table)) return taxa;
        using var command = csv.CreateCommand();
        command.CommandText = $"SELECT taxonId, subpopulationName, taxonomicNotes FROM {table}";
        using var reader = command.ExecuteReader();
        while (reader.Read()) {
            taxa[reader.GetInt64(0)] = (Text(reader, 1), Text(reader, 2));
        }
        return taxa;
    }

    private static Dictionary<long, DateTime?> ImportDates(SqliteConnection csv) {
        var dates = new Dictionary<long, DateTime?>();
        if (!TableExists(csv, "import_metadata")) return dates;
        using var command = csv.CreateCommand();
        command.CommandText = "SELECT id, started_at FROM import_metadata";
        using var reader = command.ExecuteReader();
        while (reader.Read()) {
            dates[reader.GetInt64(0)] = DateTime.TryParse(Text(reader, 1), CultureInfo.InvariantCulture,
                DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var at) ? at : null;
        }
        return dates;
    }

    private static bool TableExists(SqliteConnection connection, string table) {
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = @name";
        command.Parameters.AddWithValue("@name", table);
        return command.ExecuteScalar() is not null;
    }

    private static string? Text(SqliteDataReader reader, int i) {
        if (reader.IsDBNull(i)) return null;
        var text = reader.GetValue(i).ToString();
        return string.IsNullOrWhiteSpace(text) ? null : text;
    }
}

/// The export's credit type names in the API's words.
internal static class IucnCreditTypes {
    /// "RedListAssessors" gives "assessor", "RedListFacilitators" "facilitators", "Institutions"
    /// "institutions"; a name the export may add later is lower-cased without its "RedList" prefix.
    public static string FromExport(string type) => type.Trim() switch {
        "RedListAssessors" => "assessor",
        "RedListEvaluators" => "evaluator",
        "RedListContributors" => "contributor",
        "RedListFacilitators" => "facilitators",
        "Institutions" => "institutions",
        var other => (other.StartsWith("RedList", StringComparison.Ordinal) ? other["RedList".Length..] : other).ToLowerInvariant(),
    };
}
