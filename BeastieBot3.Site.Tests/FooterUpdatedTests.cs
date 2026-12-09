using BeastieBot3.Site.Display;

namespace BeastieBot3.Site.Tests;

// The footer's "Data last updated" line, for each mix of IUCN sources a site database can have.
public class FooterUpdatedTests {
    [Fact]
    public void ApiAndCsvDownload() =>
        Assert.Equal("Data last updated on 9 December 2026. Most assessments downloaded from the IUCN Red List API between 16 November 2025 "
            + "and 3 October 2026, and the rest taken from IUCN's CSV download of 9 December 2026.",
            SiteText.FooterUpdated("9 December 2026", "between 16 November 2025 and 3 October 2026", "9 December 2026"));

    [Fact]
    public void ApiOnly() =>
        Assert.Equal("Data last updated on 2 October 2026. Assessments downloaded from the IUCN Red List API between 18 August and 1 September 2026.",
            SiteText.FooterUpdated("2 October 2026", "between 18 August and 1 September 2026"));

    [Fact]
    public void CsvDownloadOnly() =>
        Assert.Equal("Data last updated on 9 December 2026. Assessments taken from IUCN's CSV download of 9 December 2026.",
            SiteText.FooterUpdated("9 December 2026", null, "9 December 2026"));
}
