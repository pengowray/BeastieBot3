using BeastieBot3.Iucn.Doi;
using BeastieBot3.SiteBuild;
using Microsoft.Data.Sqlite;

namespace BeastieBot3.Tests.Doi;

// SiteLinkReaders.ReadDoiCache: the DOIs doi.org last answered "not found" for, which the site build
// does not take from IUCN's citation text.
public class SiteDoiNotFoundTests {
    [Fact]
    public void ReadsDoisWhoseLatestLookupWasNotFoundAndCrossrefDoesNotList() {
        var path = Path.Combine(Path.GetTempPath(), $"doi-not-found-{Guid.NewGuid():N}.sqlite");
        try {
            var at = new DateTime(2026, 12, 16, 0, 0, 0, DateTimeKind.Utc);
            using (var store = IucnDoiCacheStore.Open(path)) {
                store.LogLookups(new[] {
                    // Not found, and nothing later: used.
                    new DoiLookupLogRow(6006724, "10.2305/IUCN.UK.2009-2.RLTS.T165364A6006724.en", at, 404, 100, null, DoiLookupVerdicts.NotFound),
                    // Not found, then found: the latest answer wins.
                    new DoiLookupLogRow(20, "10.83278/IUCN.UK.2026-2.RLTS.T2A20", at, 404, 100, null, DoiLookupVerdicts.NotFound),
                    new DoiLookupLogRow(20, "10.83278/IUCN.UK.2026-2.RLTS.T2A20", at.AddDays(1), 200, 1, "https://www.iucnredlist.org/species/2/20", DoiLookupVerdicts.Accepted),
                    // Not found, but Crossref's list has it.
                    new DoiLookupLogRow(30, "10.2305/IUCN.UK.2004.RLTS.T3A30.en", at, 404, 100, null, DoiLookupVerdicts.NotFound),
                });
            }
            using (var connection = new SqliteConnection($"Data Source={path}")) {
                connection.Open();
                using var insert = connection.CreateCommand();
                insert.CommandText = """
                    INSERT INTO crossref_works (doi, taxon_id, assessment_id, listing_id)
                    VALUES ('10.2305/IUCN.UK.2004.RLTS.T3A30.en', 3, 30, 1)
                    """;
                insert.ExecuteNonQuery();
            }

            var dois = new SiteDoiSources();
            SiteLinkReaders.ReadDoiCache(path, dois, new SiteBuildStats(), CancellationToken.None);

            Assert.Equal(new[] { "10.2305/IUCN.UK.2009-2.RLTS.T165364A6006724.en" }, dois.NotFoundAtDoiOrg.ToArray());
            Assert.Contains("10.2305/IUCN.UK.2009-2.RLTS.T165364A6006724.EN", dois.NotFoundAtDoiOrg);
        } finally {
            SqliteConnection.ClearAllPools();
            File.Delete(path);
        }
    }
}
