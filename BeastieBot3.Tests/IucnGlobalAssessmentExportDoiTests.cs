using BeastieBot3.WikidataEdits;
using Microsoft.Data.Sqlite;

namespace BeastieBot3.Tests;

// Pins how the Wikidata dry run takes a DOI from the CSV export's DOI list: only for an assessment
// whose citation has none, only when the DOI names the assessment's own ids, and in canonical
// spelling (a 10.83278 DOI keeps having no language suffix).
public sealed class IucnGlobalAssessmentExportDoiTests : IDisposable {
    private readonly string _path = Path.Combine(Path.GetTempPath(), "export-dois-" + Guid.NewGuid().ToString("N") + ".sqlite");

    public void Dispose() {
        SqliteConnection.ClearAllPools();
        try { File.Delete(_path); } catch (IOException) { }
    }

    private static IucnGlobalAssessment Assessment(long taxon, long assessment, string? doi = null) => new() {
        TaxonId = taxon,
        AssessmentId = assessment,
        ScientificName = "Xus yus",
        IsInfrarank = false,
        CategoryCode = "LC",
        Url = $"https://www.iucnredlist.org/species/{taxon}/{assessment}",
        Doi = doi,
        DownloadedAtUtc = new DateTime(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc),
    };

    [Fact]
    public void WithExportDoi_TakesTheExportsDoiWhenItNamesTheAssessment() {
        var result = IucnGlobalAssessmentReader.WithExportDoi(Assessment(3755, 302397385),
            "https://dx.doi.org/10.83278/iucn.uk.2026-2.rlts.t3755a302397385");
        Assert.Equal("10.83278/IUCN.UK.2026-2.RLTS.T3755A302397385", result.Doi);
    }

    [Fact]
    public void WithExportDoi_KeepsTheCitationsDoi_AndRefusesOtherIds() {
        var cited = Assessment(1, 2, "10.2305/IUCN.UK.2020-1.RLTS.T1A2.en");
        Assert.Same(cited, IucnGlobalAssessmentReader.WithExportDoi(cited, "https://dx.doi.org/10.2305/IUCN.UK.2020-2.RLTS.T1A2.en"));

        var plain = Assessment(1, 2);
        Assert.Same(plain, IucnGlobalAssessmentReader.WithExportDoi(plain, "https://dx.doi.org/10.2305/IUCN.UK.2016-2.RLTS.T1A99.en"));
        Assert.Same(plain, IucnGlobalAssessmentReader.WithExportDoi(plain, "https://dx.doi.org/10.2305/IUCN.UK.2016-2.RLTS.T9A2.en"));
        Assert.Same(plain, IucnGlobalAssessmentReader.WithExportDoi(plain, null));
    }

    [Fact]
    public void AddExportDois_ReadsTheDoiListOfTheIucnDatabase() {
        using (var connection = new SqliteConnection($"Data Source={_path}")) {
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = """
                CREATE TABLE export_dois (import_id INTEGER, assessmentId INTEGER, scientificName TEXT, taxonId INTEGER, doi TEXT);
                INSERT INTO export_dois VALUES (1, 302397385, NULL, 3755, 'https://dx.doi.org/10.83278/IUCN.UK.2026-2.RLTS.T3755A302397385');
                INSERT INTO export_dois VALUES (1, 2, NULL, 1, 'https://dx.doi.org/10.2305/IUCN.UK.2020-2.RLTS.T1A2.en');
                """;
            command.ExecuteNonQuery();
        }
        var byTaxon = new Dictionary<long, IucnGlobalAssessment> {
            [3755] = Assessment(3755, 302397385),
            [1] = Assessment(1, 2, "10.2305/IUCN.UK.2020-1.RLTS.T1A2.en"),
            [5] = Assessment(5, 6),
        };

        Assert.Equal(1, IucnGlobalAssessmentReader.AddExportDois(byTaxon, _path, CancellationToken.None));
        Assert.Equal("10.83278/IUCN.UK.2026-2.RLTS.T3755A302397385", byTaxon[3755].Doi);
        Assert.Equal("10.2305/IUCN.UK.2020-1.RLTS.T1A2.en", byTaxon[1].Doi);
        Assert.Null(byTaxon[5].Doi);
    }

    [Fact]
    public void AddExportDois_WithoutADoiList_AddsNothing() {
        using (var connection = new SqliteConnection($"Data Source={_path}")) {
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = "CREATE TABLE assessments (assessmentId INTEGER)";
            command.ExecuteNonQuery();
        }
        var byTaxon = new Dictionary<long, IucnGlobalAssessment> { [3755] = Assessment(3755, 302397385) };
        Assert.Equal(0, IucnGlobalAssessmentReader.AddExportDois(byTaxon, _path, CancellationToken.None));
    }
}
