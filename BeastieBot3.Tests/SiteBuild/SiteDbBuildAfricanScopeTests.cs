using BeastieBot3.Iucn;
using BeastieBot3.Shared.Wikitext;
using BeastieBot3.SiteBuild;
using static BeastieBot3.Tests.SiteBuild.SiteBuildSourceFixture;

namespace BeastieBot3.Tests.SiteBuild;

// African regional assessments. Since release 2026-2 the IUCN API gives them an empty scopes[], and
// their citation text no region; rules/iucn-african-scopes.csv has the regions. Bithynia leachii's
// assessment 283500626 and its citation are IUCN's, as downloaded on 11 December 2026.
public sealed class SiteDbBuildAfricanScopeTests : IDisposable {
    private const long Bithynia = 155649;
    private const long NorthernAfrica2025 = 283500626;
    private const long NorthernAfrica2010 = 4815801;
    private const long NoScope2005 = 4815802;

    private readonly SiteBuildSourceFixture _sources = new();

    public void Dispose() => _sources.Dispose();

    [Fact]
    public void Build_TakesTheRegionFromTheFile_WhenTheApiGivesNoScope() {
        var (output, stats) = Build(IucnAfricanScopes.Parse([
            "# comment", "assessment_id,regions", "283500626,Northern Africa", "4815801,Northern Africa; Pan-Africa"]));
        using var db = OpenReadOnly(output);

        Assert.Equal("Northern Africa", Scope(db, NorthernAfrica2025));
        Assert.Equal("Northern Africa", Scope(db, NorthernAfrica2010));
        // Not in the file: still an assessment with no scope.
        Assert.Equal("", Scope(db, NoScope2005));
        Assert.Equal((1, 1), (stats.ApiHeadersAfricanScope, stats.ApiHeadersNoScope));

        // The citation's title gets the region, and the amended version is linked to the one it replaced.
        Assert.Equal("Northern Africa", Citation(db, NorthernAfrica2025).RegionalScope);
        Assert.Equal(NorthernAfrica2025.ToString(), Scalar(db, $"SELECT replaced_by_assessment_id FROM assessment WHERE assessment_id = {NorthernAfrica2010}"));
    }

    [Fact]
    public void Build_LeavesTheScopeEmpty_WithoutTheFile() {
        var (output, stats) = Build(IucnAfricanScopes.None);
        using var db = OpenReadOnly(output);

        Assert.Equal("", Scope(db, NorthernAfrica2010));
        Assert.Null(Citation(db, NorthernAfrica2025).RegionalScope);
        Assert.Equal((0, 2), (stats.ApiHeadersAfricanScope, stats.ApiHeadersNoScope));
    }

    [Theory]
    [InlineData("12345")]
    [InlineData("12345,")]
    [InlineData("x,Pan-Africa")]
    public void Parse_NamesTheLineItCannotRead(string row) =>
        Assert.Contains("line 2", Assert.Throws<InvalidOperationException>(() => IucnAfricanScopes.Parse(["assessment_id,regions", row])).Message);

    [Fact]
    public void Parse_RefusesAnAssessmentListedTwice() =>
        Assert.Contains("listed twice", Assert.Throws<InvalidOperationException>(
            () => IucnAfricanScopes.Parse(["1,Pan-Africa", "1,Eastern Africa"])).Message);

    // The file in the repository reads, and has only African regions besides the Mediterranean.
    [Fact]
    public void TheRulesFileReads() {
        var path = Path.Combine(AppContext.BaseDirectory, "rules", IucnAfricanScopes.FileName);
        var scopes = IucnAfricanScopes.Parse(File.ReadLines(path), path);
        Assert.Equal(3004, scopes.Count);
        Assert.Equal("Northern Africa", scopes.ScopeOf(NorthernAfrica2025));
        Assert.Equal("Pan-Africa", scopes.ScopeOf(4778720));
        Assert.Null(scopes.ScopeOf(1));
    }

    private static string? Scope(Microsoft.Data.Sqlite.SqliteConnection db, long id) =>
        Scalar(db, $"SELECT scope FROM assessment WHERE assessment_id = {id}");

    private static IucnCitationParts Citation(Microsoft.Data.Sqlite.SqliteConnection db, long id) =>
        IucnCitationParts.FromJson(Scalar(db, $"SELECT citation_json FROM assessment WHERE assessment_id = {id}")!)!;

    private (string Output, SiteBuildStats Stats) Build(IucnAfricanScopes africanScopes) {
        var iucn = _sources.PathOf("iucn.sqlite");
        var cache = _sources.PathOf("cache.sqlite");
        var output = _sources.PathOf("site.sqlite");
        WriteIucnCsv(iucn, "2026-2", """
                (1, 155649, 'Bithynia leachii', 'ANIMALIA', 'MOLLUSCA', 'GASTROPODA', 'LITTORINIMORPHA', 'BITHYNIIDAE', 'Bithynia', 'leachii', NULL, NULL, NULL, NULL, '(Sheppard, 1823)', NULL)
            """, """
                (1, 283500626, 155649, 'Bithynia leachii', 'Least Concern', NULL, '2025', '2009-01-01 00:00:00 UTC', '3.1', NULL, NULL, 'Unknown', 'false', 'false', 'Northern Africa')
            """);
        var record = $$"""
            {"sis_id":155649,"taxon":{"sis_id":155649,"scientific_name":"Bithynia leachii","species_taxa":[],"subpopulation_taxa":[],"infrarank_taxa":[],
              "species":true,"subpopulation":false,"infrarank":false,"common_names":[],"synonyms":[]},
             "assessments":[{{Header(NorthernAfrica2025, Bithynia, true, "2025", "LC", scopes: "[]")}},
                            {{Header(NorthernAfrica2010, Bithynia, false, "2010", "LC", scopes: "[]")}},
                            {{Header(NoScope2005, Bithynia, false, "2005", "LC", scopes: "[]")}}]}
            """;
        WriteApiCache(cache,
            new[] { new CachedTaxonRecord(1, Bithynia, record) },
            new[] {
                new CachedAssessment(NorthernAfrica2025, Bithynia, "2026-12-11T06:00:00Z", Payload(NorthernAfrica2025, Bithynia, "Bithynia leachii", "2025",
                    "Van Damme, D. & Ghamizi, M. 2025. Bithynia leachii (amended version of 2010 assessment). The IUCN Red List of Threatened Species 2025: e.T155649A283500626. https://dx.doi.org/10.2305/IUCN.UK.2025-2.RLTS.T155649A283500626.EN. Accessed on 11 December 2026.",
                    "Van Damme, D. & Ghamizi, M.", 2, scopes: "[]")),
            });
        var stats = new SiteDbBuild(new SiteBuildInputs {
            IucnDatabase = iucn,
            ApiCache = cache,
            AfricanScopes = africanScopes,
            Output = output,
        }, QuietConsole()).Run(CancellationToken.None);
        return (output, stats);
    }
}
