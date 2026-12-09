using System.Globalization;
using System.Text.RegularExpressions;

namespace BeastieBot3.Site.Data;

/// IUCN ids in search text. Accepted, ignoring case and surrounding punctuation:
///   T22823A14871490, e.T22823A14871490, e.T22823A14871490.en (the end of an IUCN DOI)
///   T22823 (taxon id), A14871490 (assessment id)
///   22823 (either: Number is set, and the search looks for both)
///   a DOI, with or without "doi:" or a doi.org address: 10.2305/IUCN.UK.2016-3.RLTS.T22823A14871490.en
///   a Red List page address: iucnredlist.org/species/22823/14871490, or /species/22823, or the PDF
///   of an assessment, iucnredlist.org/species/pdf/14871490, or an address of the Red List's
///   earlier sites, which give the taxon id only: iucnredlist.org/details/22823/0,
///   /apps/redlist/details/22823 (every form is listed on RedListAddress)
///   a Wikidata item: Q33609, or its address (wikidata.org/wiki/Q33609, wikidata.org/entity/Q33609)
///   a Wikidata property: P31, or its address (wikidata.org/wiki/Property:P31, wikidata.org/entity/P31)
/// An IUCN DOI is read for the ids in it, so an errata version whose DOI names the assessment it
/// corrects finds that assessment, whose history row links the errata version.
/// WikidataItem is the item's number (33609 for Q33609), looked up as a taxon's item and as an
/// assessment's item. WikidataProperty is a property's number (31 for P31).
public sealed record IdQuery(long? TaxonId, long? AssessmentId, long? Number, long? WikidataItem = null, long? WikidataProperty = null) {
    // Longer numbers than this are not ids and would overflow long.
    private const int MaxDigits = 15;

    private static readonly Regex TaxonAndAssessment = new(
        @"^(?:e\.)?t(\d{1,15})a(\d{1,15})(?:\.en)?$", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
    private static readonly Regex TaxonOnly = new(@"^t(\d{1,15})$", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
    private static readonly Regex AssessmentOnly = new(@"^a(\d{1,15})$", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);
    private static readonly Regex Digits = new(@"^\d{1,15}$", RegexOptions.CultureInvariant);
    private static readonly Regex WikidataQid = new(@"^q(\d{1,15})$", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    private static readonly Regex WikidataPid = new(@"^p(\d{1,15})$", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    // "https://www.wikidata.org/wiki/Q33609", "m.wikidata.org/wiki/Q33609", "wikidata.org/entity/Q33609",
    // "wikidata.org/wiki/Property:P31", "wikidata.org/entity/P31".
    private static readonly Regex WikidataUrl = new(
        @"wikidata\.org/(?:wiki|entity)/(?:Special:EntityPage/)?(?:(?<q>Q)|(?:Property:)?(?<p>P))(?<n>\d{1,15})(?:[?#].*)?$",
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    // An IUCN DOI anywhere in the text: "10.2305/IUCN.UK.2016-3.RLTS.T22823A14871490.en", or since
    // release 2026-2 "10.83278/IUCN.UK.2026-2.RLTS.T3755A302397385".
    private static readonly Regex Doi = new(
        @"10\.(?:2305|83278)/[^\s]*?\bT(\d{1,15})A(\d{1,15})\b", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    /// Whether the text was an IUCN taxon id, assessment id, or a Red List address or IUCN DOI with
    /// one in it. A plain number (Number) is not counted: it is also searched as a name.
    public bool HasIucnIds => TaxonId is not null || AssessmentId is not null;

    /// The ids in the text, or null when the text is not one of the accepted forms.
    public static IdQuery? Parse(string? text) {
        var query = ParseForms(text);
        return query is { TaxonId: null, AssessmentId: null, Number: null, WikidataItem: null, WikidataProperty: null } ? null : query;
    }

    private static IdQuery? ParseForms(string? text) {
        if (string.IsNullOrWhiteSpace(text)) {
            return null;
        }
        var trimmed = text.Trim().Trim('.', ',', ';', ':', '(', ')', '[', ']', '<', '>', '"', '\'');
        if (trimmed.Length == 0) {
            return null;
        }

        if (Doi.Match(trimmed) is { Success: true } doi) {
            return new IdQuery(ToId(doi.Groups[1].Value), ToId(doi.Groups[2].Value), null);
        }
        if (RedListAddress.Find(trimmed) is { } address) {
            return new IdQuery(address.TaxonId, address.AssessmentId, null);
        }
        if (TaxonAndAssessment.Match(trimmed) is { Success: true } both) {
            return new IdQuery(ToId(both.Groups[1].Value), ToId(both.Groups[2].Value), null);
        }
        if (TaxonOnly.Match(trimmed) is { Success: true } taxon) {
            return new IdQuery(ToId(taxon.Groups[1].Value), null, null);
        }
        if (AssessmentOnly.Match(trimmed) is { Success: true } assessmentOnly) {
            return new IdQuery(null, ToId(assessmentOnly.Groups[1].Value), null);
        }
        if (WikidataQid.Match(trimmed) is { Success: true } qid) {
            return new IdQuery(null, null, null, ToId(qid.Groups[1].Value));
        }
        if (WikidataPid.Match(trimmed) is { Success: true } pid) {
            return new IdQuery(null, null, null, null, ToId(pid.Groups[1].Value));
        }
        if (WikidataUrl.Match(trimmed) is { Success: true } entityUrl) {
            var n = ToId(entityUrl.Groups["n"].Value);
            return entityUrl.Groups["q"].Success ? new IdQuery(null, null, null, n) : new IdQuery(null, null, null, null, n);
        }
        if (Digits.IsMatch(trimmed)) {
            return new IdQuery(null, null, ToId(trimmed));
        }
        return null;
    }

    private static long? ToId(string digits) =>
        digits.Length <= MaxDigits && long.TryParse(digits, NumberStyles.None, CultureInfo.InvariantCulture, out var n) && n > 0
            ? n
            : null;
}
