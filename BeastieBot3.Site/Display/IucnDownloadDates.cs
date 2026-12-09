using System.Globalization;
using BeastieBot3.Shared.SiteData;
using BeastieBot3.Site.Data;

namespace BeastieBot3.Site.Display;

/// Where and when the site database's IUCN assessment details were downloaded, ready to show.
/// ApiRange: when the IUCN Red List API payloads were downloaded ("between 16 November 2025 and
/// 3 October 2026"), null when the build read none. ExportCount and ExportDate: the assessments whose
/// details came from IUCN's CSV download (export) and the date it was read ("9 December 2026"), both
/// null when there were none. Used by the footer and the About page (SiteText.FooterUpdated,
/// IucnVersionCell, AccessDateSources).
public sealed record IucnDownloadDates(string? ApiRange, int? ExportCount, string? ExportDate) {
    public static readonly IucnDownloadDates None = new(null, null, null);

    /// The dates in a site database's meta table (`site build-db` writes them).
    public static IucnDownloadDates From(SiteSnapshot? snapshot) {
        if (snapshot is null) return None;
        var apiRange = SiteFormat.TryParseDate(snapshot.Get(SiteDbSchema.MetaKeys.IucnApiDownloadedFrom), out var from)
            && SiteFormat.TryParseDate(snapshot.Get(SiteDbSchema.MetaKeys.IucnApiDownloadedTo), out var to)
            ? SiteFormat.DateRange(from, to) : null;
        var hasExport = int.TryParse(snapshot.Get(SiteDbSchema.MetaKeys.IucnExportDetailsCount), NumberStyles.None, CultureInfo.InvariantCulture, out var count)
            & SiteFormat.TryParseDate(snapshot.Get(SiteDbSchema.MetaKeys.IucnExportDetailsDownloaded), out var day);
        return new IucnDownloadDates(apiRange, hasExport ? count : null, hasExport ? SiteFormat.Date(day) : null);
    }
}
