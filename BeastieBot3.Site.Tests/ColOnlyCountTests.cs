using BeastieBot3.Site.Data;
using BeastieBot3.Site.Display;
using Microsoft.Extensions.DependencyInjection;

namespace BeastieBot3.Site.Tests;

// SiteQueries.GetColOnlySpeciesCount: the Catalogue of Life species in a group that IUCN does not
// have, which the status update page shows in its "Compare with" list. It must be the number of
// species the comparison adds for the group (SiteListScopeLookup.ExtraSpeciesIn).
public sealed class ColOnlyCountTests(SiteFactory factory) : IClassFixture<SiteFactory> {
    private static void SameAsTheComparison(IServiceProvider services, IEnumerable<GroupRow> groups) {
        var queries = services.GetRequiredService<SiteQueries>();
        using var statuses = queries.OpenStatusLookup();
        var lookup = new SiteListScopeLookup(queries, new SpeciesTableQueries(services.GetRequiredService<SiteDatabase>()), statuses);
        foreach (var group in groups) {
            Assert.True(lookup.ExtraSpeciesIn(group).Count == queries.GetColOnlySpeciesCount(group.NodeId), $"{group.Rank} {group.Name}");
        }
    }

    [Fact]
    public void TheCountIsTheNumberOfSpeciesTheComparisonAdds() {
        var queries = factory.Services.GetRequiredService<SiteQueries>();
        var ursus = Assert.Single(queries.FindGroups("genus", "Ursus"));
        // Ursus americanus and Ursus arctos; Ursus maritima is only on Wikidata.
        Assert.Equal(2, queries.GetColOnlySpeciesCount(ursus.NodeId));
        var path = queries.GetGroupPath(ursus.NodeId);
        Assert.All(path, group => Assert.Equal(2, queries.GetColOnlySpeciesCount(group.NodeId)));
        SameAsTheComparison(factory.Services, path.SelectMany(group => queries.GetGroupsWithin(group).Append(group)).DistinctBy(g => g.NodeId));
    }

    [Fact]
    public void AnOptionGivesTheCountAsMoreSpecies() {
        var queries = factory.Services.GetRequiredService<SiteQueries>();
        var ursus = Assert.Single(queries.FindGroups("genus", "Ursus"));
        Assert.Equal($"Genus Ursus ({ursus.SpeciesCount} species, 2 more in CoL)", UpdateText.ScopeOption(ursus, 2));
        Assert.Equal($"Genus Ursus ({ursus.SpeciesCount} species)", UpdateText.ScopeOption(ursus));
    }

    /// The same check on a full site database, when LIVE_SITE_DB names one:
    /// LIVE_SITE_DB=~/datasets/beastiebot/site.sqlite dotnet test BeastieBot3.Site.Tests --filter ColOnly
    [Fact]
    public void TheCountIsTheSameOnAFullDatabase() {
        if (Environment.GetEnvironmentVariable("LIVE_SITE_DB") is not { Length: > 0 } path) {
            return;
        }
        using var live = new LiveSiteFactory(path);
        var queries = live.Services.GetRequiredService<SiteQueries>();
        (string Rank, string Name)[] groups = [("family", "Felidae"), ("family", "Muridae"), ("order", "Dasyuromorphia"), ("genus", "Corvus"),
            ("family", "Orchidaceae"), ("subfamily", "Murinae"), ("family", "Molossidae"), ("class", "Aves")];
        SameAsTheComparison(live.Services, groups.SelectMany(g => queries.FindGroups(g.Rank, g.Name)));
    }

    private sealed class LiveSiteFactory(string path) : SiteFactory {
        protected override string DatabasePath => path;
    }
}
