using BeastieBot3.Iucn.Sources;
using BeastieBot3.SiteBuild;
using Microsoft.Data.Sqlite;

namespace BeastieBot3.Tests.Iucn;

// IucnExportTaxonNames: a taxon's IUCN common names and synonyms from the CSV export's tables, and
// how SiteApiTaxaReader turns them into the names the site stores.
public class IucnExportTaxonNamesTests {
    [Theory]
    [InlineData("Platemys radiolata ssp. spixii (Duméril & Bibron, 1835)", "Platemys", "radiolata", "spixii")]
    [InlineData("Phasis thyra fma. egrerides Riley, 1938", "Phasis", "thyra", "egrerides")]
    [InlineData("Rosa canina var. dumalis", "Rosa", "canina", "dumalis")]
    // A rank marker followed by a capitalised word is an authority, not a name.
    [InlineData("Rosa canina f. Smith", "Rosa", "canina", null)]
    [InlineData("Rosa canina", "Rosa", "canina", null)]
    [InlineData(null, "Rosa", "canina", null)]
    public void InfraNameFromFullName_TakesTheWordAfterTheRankMarker(string? fullName, string genus, string species, string? expected) =>
        Assert.Equal(expected, IucnExportTaxonNames.InfraNameFromFullName(fullName, genus, species));

    [Fact]
    public void Read_GivesNamesAsTheSiteStoresThem() {
        using var csv = new SqliteConnection("Data Source=:memory:");
        csv.Open();
        Execute(csv, """
            CREATE TABLE export_common_names (taxonId TEXT, scientificName TEXT, name TEXT, language TEXT, main TEXT);
            CREATE TABLE export_synonyms (taxonId TEXT, scientificName TEXT, name TEXT, genusName TEXT, speciesName TEXT, speciesAuthor TEXT, infraType TEXT, infrarankAuthor TEXT);
            INSERT INTO export_common_names VALUES
                ('10', 'Canis lupus', 'Lobo', 'Spanish; Castilian', 'False'),
                ('10', 'Canis lupus', 'Grey Wolf', 'English', 'True'),
                ('11', 'Canis simensis', 'Other', 'English', 'True');
            INSERT INTO export_synonyms VALUES
                ('10', 'Canis lupus', 'Canis lycaon Schreber, 1775', 'Canis', 'lycaon', 'Schreber, 1775', NULL, NULL),
                ('10', 'Canis lupus', 'Canis lupus ssp. arabs Pocock, 1934', 'Canis', 'lupus', NULL, 'ssp.', 'Pocock, 1934');
            """);

        var names = IucnExportTaxonNames.Read(csv, new HashSet<long> { 10 }, CancellationToken.None);

        var wolf = Assert.Single(names).Value;
        Assert.Equal(IucnDetailSource.CsvExport, wolf.Source);
        var common = SiteApiTaxaReader.CommonNames(wolf.CommonNames);
        Assert.Equal(new IucnCommonName("Grey Wolf", "en", true), common[0]);
        Assert.Equal(new IucnCommonName("Lobo", "es", false), common[1]);
        var synonyms = SiteApiTaxaReader.Synonyms(wolf.Synonyms, new SiteBuildStats());
        Assert.Contains(new SiteSynonym("Canis lycaon", "Schreber, 1775"), synonyms);
        Assert.Contains(new SiteSynonym("Canis lupus ssp. arabs", "Pocock, 1934"), synonyms);
    }

    private static void Execute(SqliteConnection connection, string sql) {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }
}
