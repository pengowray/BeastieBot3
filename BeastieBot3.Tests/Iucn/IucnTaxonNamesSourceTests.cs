using BeastieBot3.CommonNames;
using BeastieBot3.Iucn;
using BeastieBot3.Iucn.Sources;
using Microsoft.Data.Sqlite;

namespace BeastieBot3.Tests.Iucn;

// IucnTaxonNamesSource: a taxon's IUCN common names and synonyms from the API cache's taxon record,
// the subpopulation_taxa[] entry that lists a subpopulation, or the CSV export; and the readers that
// use it (common-names aggregate, CommonNameProvider, IucnSynonymService).
public class IucnTaxonNamesSourceTests {
    // Taxon 10 has its own record and export rows; 20 has only export rows; 30 is a subpopulation
    // listed in 10's record; 40 has a record with no names; 50 has a record that is not JSON and
    // export rows.
    private const string ApiDdl = """
        CREATE TABLE taxa (id INTEGER PRIMARY KEY, root_sis_id INTEGER NOT NULL UNIQUE, json TEXT NOT NULL);
        CREATE TABLE taxa_lookup (sis_id INTEGER NOT NULL, taxa_id INTEGER NOT NULL, root_sis_id INTEGER NOT NULL, scope TEXT NOT NULL);
        INSERT INTO taxa VALUES
            (1, 10, '{"taxon":{"sis_id":10,"scientific_name":"Canis lupus","common_names":[
                {"main":false,"name":"Timber Wolf","language":"eng"},{"main":true,"name":"Grey Wolf","language":"eng"},
                {"main":false,"name":"Lobo","language":"spa"}],
              "synonyms":[{"name":"Canis lycaon Schreber, 1775","genus_name":"Canis","species_name":"lycaon"}],
              "subpopulation_taxa":[{"sis_id":30,"scientific_name":"Canis lupus Isle Royale subpopulation",
                "common_names":[{"main":true,"name":"Isle Royale Wolf","language":"eng"}],"synonyms":[]}]}}'),
            (2, 40, '{"taxon":{"sis_id":40,"scientific_name":"Vulpes lagopus","common_names":[],"synonyms":[]}}'),
            (3, 50, 'not json');
        INSERT INTO taxa_lookup VALUES (30, 1, 10, 'subpopulation'), (10, 1, 10, 'species');
        """;

    private const string ExportDdl = """
        CREATE TABLE export_common_names (taxonId TEXT, scientificName TEXT, name TEXT, language TEXT, main TEXT);
        CREATE TABLE export_synonyms (taxonId TEXT, scientificName TEXT, name TEXT, genusName TEXT, speciesName TEXT, speciesAuthor TEXT, infraType TEXT, infrarankAuthor TEXT);
        INSERT INTO export_common_names VALUES
            ('10', 'Canis lupus', 'Wolf', 'English', 'True'),
            ('20', 'Lynx pardinus', 'Iberian Lynx', 'English', 'True'),
            ('20', 'Lynx pardinus', 'Lince ibérico', 'Spanish; Castilian', 'False'),
            ('20', 'Lynx pardinus', 'Species code: Lp', 'English', 'False'),
            ('20', 'Lynx pardinus', 'Lynx pardinus', 'English', 'False'),
            ('50', 'Felis catus', 'Cat', 'English', 'True'),
            ('40', 'Vulpes lagopus', 'Arctic Fox', 'English', 'True');
        INSERT INTO export_synonyms VALUES
            ('20', 'Lynx pardinus', 'Felis pardina Temminck, 1827', 'Felis', 'pardina', 'Temminck, 1827', NULL, NULL);
        """;

    [Fact]
    public void ApiFirst_TakesTheTaxonRecordAndFillsTaxaWithoutOneFromTheExport() {
        using var api = Open(ApiDdl);
        using var export = Open(ExportDdl);
        var source = new IucnTaxonNamesSource(api, export, IucnSourceOrder.ApiFirst);

        var all = source.ReadAll(CancellationToken.None).ToDictionary(n => n.TaxonId);

        Assert.Equal(new long[] { 10, 30, 40, 20, 50 }, all.Keys);
        Assert.Equal(IucnDetailSource.ApiPayload, all[10].Source);
        Assert.Equal("Grey Wolf", all[10].CommonNames.Single(n => n.IsMain).Name);
        Assert.Equal("Canis lupus", all[10].ScientificName);
        Assert.Equal("Isle Royale Wolf", Assert.Single(all[30].CommonNames).Name);
        // A record with no names still counts as the API's answer.
        Assert.Equal(IucnDetailSource.ApiPayload, all[40].Source);
        Assert.Empty(all[40].CommonNames);
        Assert.Equal(IucnDetailSource.CsvExport, all[20].Source);
        Assert.Equal("Lynx pardinus", all[20].ScientificName);
        Assert.Equal("Felis pardina Temminck, 1827", Assert.Single(all[20].Synonyms).FullName);
        // A record that is not JSON counts as not cached.
        Assert.Equal(IucnDetailSource.CsvExport, all[50].Source);
        Assert.Equal(1, source.UnreadableRecords);
    }

    [Fact]
    public void Get_GivesTheSameNamesAsReadAll() {
        using var api = Open(ApiDdl);
        using var export = Open(ExportDdl);
        var all = new IucnTaxonNamesSource(api, export).ReadAll(CancellationToken.None).ToDictionary(n => n.TaxonId);
        var source = new IucnTaxonNamesSource(api, export);

        foreach (var (id, expected) in all) {
            var names = source.Get(id, CancellationToken.None);
            Assert.NotNull(names);
            Assert.Equal(expected.Source, names.Source);
            Assert.Equal(expected.CommonNames, names.CommonNames);
            Assert.Equal(expected.Synonyms, names.Synonyms);
            Assert.Equal(expected.ScientificName, names.ScientificName);
        }
        Assert.Null(source.Get(99, CancellationToken.None));
    }

    [Fact]
    public void ExportFirst_TakesTheExportWhenItHasTheTaxon() {
        using var api = Open(ApiDdl);
        using var export = Open(ExportDdl);
        var source = new IucnTaxonNamesSource(api, export, IucnSourceOrder.ExportFirst);

        Assert.Equal("Wolf", Assert.Single(source.Get(10, CancellationToken.None)!.CommonNames).Name);
        Assert.Equal("Arctic Fox", Assert.Single(source.Get(40, CancellationToken.None)!.CommonNames).Name);
        // The export has no rows for the subpopulation, so its entry in the API record is used.
        Assert.Equal(IucnDetailSource.ApiPayload, source.Get(30, CancellationToken.None)!.Source);
        var all = source.ReadAll(CancellationToken.None).ToList();
        Assert.Equal(all.Count, all.Select(n => n.TaxonId).Distinct().Count());
        Assert.Equal(IucnDetailSource.CsvExport, all.Single(n => n.TaxonId == 10).Source);
    }

    [Fact]
    public void WithoutTheExportsNameTables_OnlyTheApiCacheIsRead() {
        using var api = Open(ApiDdl);
        using var export = Open("CREATE TABLE taxonomy (taxonId INTEGER);");
        var source = new IucnTaxonNamesSource(api, export);

        Assert.False(source.ExportHasNames);
        Assert.Null(source.Get(20, CancellationToken.None));
        Assert.DoesNotContain(source.ReadAll(CancellationToken.None), n => n.Source == IucnDetailSource.CsvExport);
    }

    [Fact]
    public void ExportRead_ByIndexAndByTableScan_GiveTheSameNames() {
        using var export = Open(ExportDdl);
        var wanted = new HashSet<long> { 20, 10 };

        var few = IucnExportTaxonNames.Read(export, wanted, CancellationToken.None);
        var all = IucnExportTaxonNames.Read(export, null, CancellationToken.None);

        foreach (var id in wanted) {
            Assert.Equal(all[id].CommonNames, few[id].CommonNames);
            Assert.Equal(all[id].Synonyms, few[id].Synonyms);
            Assert.Equal(all[id].ScientificName, few[id].ScientificName);
        }
    }

    [Fact]
    public void Aggregate_StoresExportNamesLikeApiNames() {
        using var api = Open(ApiDdl);
        using var export = Open(ExportDdl);
        var source = new IucnTaxonNamesSource(api, export);

        var lynx = CommonNameAggregateCommand.IucnStoreCommonNames(source.Get(20, CancellationToken.None)!).ToList();
        Assert.Equal(new[] {
            new CommonNameAggregateCommand.IucnStoreCommonName("Iberian Lynx", "en", true),
            new CommonNameAggregateCommand.IucnStoreCommonName("Lince ibérico", "es", false),
        }, lynx);
        var wolf = CommonNameAggregateCommand.IucnStoreCommonNames(source.Get(10, CancellationToken.None)!).ToList();
        Assert.Equal(new[] { "Timber Wolf", "Grey Wolf", "Lobo" }, wolf.Select(n => n.Name));
        Assert.Equal(new[] { "en", "en", "es" }, wolf.Select(n => n.Language));

        var synonyms = CommonNameAggregateCommand.IucnStoreSynonyms(source.Get(20, CancellationToken.None)!).ToList();
        Assert.Equal(("felis pardina", "Felis pardina Temminck, 1827"), Assert.Single(synonyms));
    }

    [Fact]
    public void Aggregate_KeepsTheInfraspecificNameOfASynonym() {
        var names = new IucnTaxonNames(1, IucnDetailSource.ApiPayload, [], [
            new IucnSynonymEntry("Andrena fulva  ssp. romanensis  Warncke, 1980", "Andrena", "fulva", "subspecies", "romanensis", null, null, "Warncke, 1980"),
            new IucnSynonymEntry("Felis pardina Temminck, 1827", "Felis", "pardina", null, null, null, "Temminck, 1827", null),
            new IucnSynonymEntry("Emys depressa Spix, 1824 [non Emys depressa Merrem, 1820]", null, null, null, null, null, null, null),
        ]);

        Assert.Equal(new[] { "andrena fulva ssp. romanensis", "felis pardina", "emys depressa" },
            CommonNameAggregateCommand.IucnStoreSynonyms(names).Select(s => s.Normalized));
    }

    [Fact]
    public void CommonNameProvider_PrefersIucnsMainEnglishName() {
        using var api = Open(ApiDdl);
        var wolf = new IucnTaxonNamesSource(api, null).Get(10, CancellationToken.None)!;

        Assert.Equal("Grey Wolf", CommonNameProvider.PreferredEnglishName(wolf));
        var noMain = wolf with { CommonNames = wolf.CommonNames.Select(n => n with { IsMain = false }).ToList() };
        Assert.Equal("Timber Wolf", CommonNameProvider.PreferredEnglishName(noMain));
    }

    [Fact]
    public void SynonymService_OffersExportSynonymsForTaxaWithoutARecord() {
        var folder = Directory.CreateTempSubdirectory("iucn-names-");
        try {
            var apiPath = Path.Combine(folder.FullName, "api.sqlite");
            var exportPath = Path.Combine(folder.FullName, "export.sqlite");
            WriteFile(apiPath, ApiDdl);
            WriteFile(exportPath, ExportDdl);

            using (var service = new IucnSynonymService(apiPath, exportPath, colDatabasePath: null)) {
                Assert.True(service.HasIucnSynonyms);
                var lynx = new IucnTaxonomyRow(1, 20, "Lynx pardinus", "Lynx pardinus", "ANIMALIA", null, null, null, null,
                    "Lynx", "pardinus", null, null, null, null, null);
                var candidates = service.GetCandidates(lynx, CancellationToken.None);
                Assert.Contains(new TaxonNameCandidate("Felis pardina", TaxonNameSource.IucnSynonym), candidates);
            }
        } finally {
            SqliteConnection.ClearAllPools();
            folder.Delete(recursive: true);
        }
    }

    private static SqliteConnection Open(string sql) {
        var connection = new SqliteConnection("Data Source=:memory:");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
        return connection;
    }

    private static void WriteFile(string path, string sql) {
        using var connection = new SqliteConnection($"Data Source={path};Pooling=False");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }
}
