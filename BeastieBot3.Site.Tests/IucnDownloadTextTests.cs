using BeastieBot3.Site.Display;

namespace BeastieBot3.Site.Tests;

// The sentences that say where and when the IUCN assessment details were downloaded (the footer, and
// the About page's IUCN Version cell and access date paragraph), for each mix of sources a site
// database can have: the API only, the API and the CSV export, the CSV export only.
public class IucnDownloadTextTests {
    private const string Api = "between 16 November 2025 and 3 October 2026";
    private const string Csv = "9 December 2026";
    private static readonly IucnDownloadDates ApiAndCsv = new(Api, 11094, Csv);
    private static readonly IucnDownloadDates ApiOnly = new(Api, null, null);
    private static readonly IucnDownloadDates CsvOnly = new(null, 11094, Csv);

    [Fact]
    public void Footer_ApiAndCsvDownload() =>
        Assert.Equal("Data last updated on 9 December 2026. Most assessments downloaded from the IUCN Red List API between 16 November 2025 "
            + "and 3 October 2026, and the rest taken from IUCN's CSV download of 9 December 2026.",
            SiteText.FooterUpdated("9 December 2026", ApiAndCsv));

    [Fact]
    public void Footer_NoDates() =>
        Assert.Equal("Data last updated on 9 December 2026.", SiteText.FooterUpdated("9 December 2026", IucnDownloadDates.None));

    [Fact]
    public void Footer_ApiOnly() =>
        Assert.Equal("Data last updated on 2 October 2026. Assessments downloaded from the IUCN Red List API between 18 August and 1 September 2026.",
            SiteText.FooterUpdated("2 October 2026", new IucnDownloadDates("between 18 August and 1 September 2026", null, null)));

    [Fact]
    public void Footer_CsvDownloadOnly() =>
        Assert.Equal("Data last updated on 9 December 2026. Assessments taken from IUCN's CSV download of 9 December 2026.",
            SiteText.FooterUpdated("9 December 2026", CsvOnly));

    [Fact]
    public void VersionCell_ApiAndCsvDownload() =>
        Assert.Equal("Version 2026-2. Details of most assessments downloaded from the IUCN Red List API between 16 November 2025 and 3 October 2026. "
            + "Details of 11,094 assessments taken from IUCN's CSV download of 9 December 2026.",
            SiteText.IucnVersionCell("2026-2", ApiAndCsv));

    [Fact]
    public void VersionCell_ApiOnly() =>
        Assert.Equal("Version 2026-1. Assessment details downloaded from the IUCN Red List API between 16 November 2025 and 3 October 2026.",
            SiteText.IucnVersionCell("2026-1", ApiOnly));

    [Fact]
    public void VersionCell_CsvDownloadOnly() =>
        Assert.Equal("Version 2026-2. Details of 11,094 assessments taken from IUCN's CSV download of 9 December 2026.",
            SiteText.IucnVersionCell("2026-2", CsvOnly));

    [Fact]
    public void VersionCell_NoDates() =>
        Assert.Equal("Version 2026-2.", SiteText.IucnVersionCell("2026-2", IucnDownloadDates.None));

    [Fact]
    public void AccessDate_ApiAndCsvDownload() =>
        Assert.Equal(": a date between 16 November 2025 and 3 October 2026 for details from the IUCN Red List API, "
            + "or 9 December 2026 for details from IUCN's CSV download",
            SiteText.AccessDateSources(ApiAndCsv));

    [Fact]
    public void AccessDate_ApiOnly() =>
        Assert.Equal(" from the IUCN Red List API, between 16 November 2025 and 3 October 2026", SiteText.AccessDateSources(ApiOnly));

    [Fact]
    public void AccessDate_CsvDownloadOnly() =>
        Assert.Equal(": 9 December 2026 for details from IUCN's CSV download", SiteText.AccessDateSources(CsvOnly));

    [Fact]
    public void JnccCell() {
        Assert.Equal("Spreadsheet dated 1 May 2026, downloaded on 3 June 2026", SiteText.JnccVersionCell("3 June 2026", "1 May 2026"));
        Assert.Equal("3 June 2026", SiteText.JnccVersionCell("3 June 2026", null));
    }
}
