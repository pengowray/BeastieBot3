using System.Globalization;
using BeastieBot3.Shared.Wikitext;

namespace BeastieBot3.Site.Display;

// Every sentence and label the site shows, in one place so the wording can be reviewed and changed
// without reading the pages. Pages and SiteFormat fill in the values. Strings that contain HTML are
// noted; every other string is plain text and is HTML-encoded where it is used.

public static partial class SiteText {
    public const string SiteName = "Pengo Wray's Species Check";
    /// The short name, for page titles ("Tremarctos ornatus (Spectacled bear) | Species Check") and
    /// wherever the full name does not fit or would be too much.
    public const string SiteShortName = "Species Check";
    /// The part of SiteName before SiteShortName, which the header leaves out on narrow screens.
    public const string SiteNameOwner = "Pengo Wray's ";
    public const string Description =
        "Unofficial site for looking up the IUCN Red List category of any species and copying wikitext to cite the assessment on Wikipedia.";

    // Layout
    public const string SkipToContent = "Skip to main content";
    public const string NavAbout = "About";
    public const string FooterLine1 = "Species Check is unofficial and is not affiliated with or endorsed by IUCN.";
    public const string SourceCode = "Source code";

    // Layout: theme control in the header. theme.js shows it and keeps the choice in the browser;
    // without JavaScript it stays hidden and the site follows the system setting.
    public const string ThemeLabel = "Theme";
    public const string ThemeSystem = "System";
    public const string ThemeLight = "Light";
    public const string ThemeDark = "Dark";
    /// The accessible name of the theme menu's button, with the current choice: "Theme: Dark".
    public static string ThemeName(string choice) => $"{ThemeLabel}: {choice}";

    // Home page
    public const string SearchLabel = "Search for a taxon";
    public const string SearchPlaceholder = "Scientific name, common name or synonym";
    public const string SearchButton = "Search";
    public const string ExamplesLabel = "Examples:";
    public const string WhatHeading = "On each taxon page:";
    public const string What1 = "The category, criteria and population trend of the latest global assessment";
    public const string What2 = "{{cite iucn}}, {{IUCN status}} and taxobox wikitext to copy into Wikipedia";
    public const string What3 = "Earlier and regional assessments, names, and links to Wikipedia, Wikidata and the Catalogue of Life";

    public static string DatasetSummary(string version, long globalTaxa, long assessments) =>
        $"IUCN Red List version {version}: {SiteFormat.Number(globalTaxa)} taxa with a global assessment, {SiteFormat.Number(assessments)} assessments in total";

    // Search results
    public static string SearchHeading(string query) => $"Results for “{query}”";
    public static string SearchCount(long n) => n == 1 ? "1 taxon found" : $"{SiteFormat.Number(n)} taxa found";
    public static string SearchTruncated(int shown, long n) =>
        $"Showing the first {shown} of {SiteFormat.Number(n)} taxa. Type more of the name to narrow the search.";
    public const string MatchSynonymLabel = "Matched synonym:";
    public const string MatchCommonNameLabel = "Matched common name:";
    public const string MatchCodeLabel = "Matched code:";
    public const string MatchTaxonIdLabel = "Matched IUCN taxon ID:";
    public const string MatchAssessmentIdLabel = "Matched IUCN assessment ID:";
    /// "14871490 (Global, 2016)".
    public static string MatchAssessmentId(long assessmentId, string? scope, int? year) {
        var details = string.Join(", ", new[] { scope, year?.ToString(CultureInfo.InvariantCulture) }.Where(p => !string.IsNullOrEmpty(p)));
        var id = assessmentId.ToString(CultureInfo.InvariantCulture);
        return details.Length == 0 ? id : $"{id} ({details})";
    }
    public const string MatchWikidataItemLabel = "Matched Wikidata item:";
    /// "Q900000001, the item of IUCN assessment 14871490 (Global, 2016)".
    public static string MatchAssessmentWikidataItem(string qid, long assessmentId, string? scope, int? year) =>
        $"{qid}, the item of IUCN assessment {MatchAssessmentId(assessmentId, scope, year)}";
    /// "P31 is the Wikidata property “instance of”.", with the id linked to Wikidata.
    public static string WikidataTermAfter(bool property, string label) =>
        $" is the Wikidata {(property ? "property" : "item")} “{label}”.";
    public static string WikidataPropertyNotUsed(string pid) => $"Species Check does not use Wikidata property {pid}.";
    public static string WikidataItemNotFound(string qid) =>
        $"Species Check has no taxon or assessment with Wikidata item {qid}.";
    public static string AssessmentIdNotFound(long assessmentId) =>
        $"Species Check has no assessment with IUCN assessment ID {assessmentId.ToString(CultureInfo.InvariantCulture)}.";
    /// When the search text was an IUCN id, or a Red List address or IUCN DOI with ids in it, and no
    /// taxon or assessment has them. A plain number is looked up as a taxon ID and as an assessment ID.
    public static string IucnIdNotFound(Data.IdQuery ids) {
        static string Id(long id) => id.ToString(CultureInfo.InvariantCulture);
        return ids switch {
            { Number: { } n } =>
                $"Species Check has no taxon with IUCN taxon ID {Id(n)} and no assessment with IUCN assessment ID {Id(n)}. Check the number, or search for the taxon by name.",
            { TaxonId: { } t, AssessmentId: { } a } =>
                $"Species Check has no taxon with IUCN taxon ID {Id(t)} and no assessment with IUCN assessment ID {Id(a)}. Check the IDs, or search for the taxon by name.",
            { TaxonId: { } t } => $"Species Check has no taxon with IUCN taxon ID {Id(t)}. Check the ID, or search for the taxon by name.",
            { AssessmentId: { } a } => $"Species Check has no assessment with IUCN assessment ID {Id(a)}. Check the ID, or search for the taxon by name.",
            _ => string.Empty,
        };
    }
    public static string NoResults(string query) =>
        $"No taxa found for “{query}”. Check the spelling, or search for the scientific name. If the spelling is right, the taxon may not be on the IUCN Red List.";
    /// Before the links to searches with a misspelled word corrected, when a search found nothing.
    public const string SimilarNames = "Similar names:";

    public const string TooShort = "Search term too short. Enter at least 2 letters or digits.";
    public const string NoGlobalShort = "No global assessment";
    /// In a list of taxa, in place of the category, for a taxon that is not in the release.
    public const string NoCurrentShort = "No current assessment";

    public static string? KindLabel(string kind) => kind switch {
        "subspecies" => "Subspecies",
        "variety" => "Variety",
        "subpopulation" => "Subpopulation",
        _ => null,
    };

    // Taxon page: arriving from a search
    public static string ArrivedSynonym(string query) => $"“{query}” is a synonym of this taxon.";
    public static string ArrivedCommonName(string query) => $"“{query}” is a common name of this taxon.";
    /// code: as stored ("CROW"); source: the name's source ("iucn", "col", "wikidata").
    public static string ArrivedCode(string code, string? source) => source switch {
        "iucn" => $"“{code}” is a species code that IUCN lists for this taxon.",
        "wikidata" => $"“{code}” is a code that Wikidata lists among this taxon's English names.",
        _ => $"“{code}” is a code that the Catalogue of Life lists among this taxon's English names.",
    };
    /// The line for a search that found this taxon by a name of this type (NameTypes). name, source:
    /// the matched name as stored and its source, for a code.
    public static string Arrived(string? nameType, string query, string? name = null, string? source = null) => nameType switch {
        "synonym" => ArrivedSynonym(query),
        "code" => ArrivedCode(name ?? query, source),
        _ => ArrivedCommonName(query),
    };
    public static string ArrivedAllResults(string query) => $"See all search results for “{query}”";

    // Taxon page: names
    public const string NamesEnglish = "English common names";
    public const string NamesOtherLanguages = "Common names in other languages";
    public const string NamesSynonyms = "Synonyms";
    public const string NamesPossibleSynonyms = "Possible synonyms";
    public const string PossibleSynonymsIntro = "Found by comparing names. No source lists these names as synonyms of this taxon, so check each one before treating it as a synonym.";
    public const string ColPossibleSynonymFoundIn = "Found in";
    /// The note under a possible synonym: on the provisional name's page, the formal name; on the
    /// formal name's page, the provisional name.
    public const string PossibleSynonymFormalName = "May be the formal name of this species, described after IUCN assessed it.";
    public const string PossibleSynonymProvisionalName = "May be the provisional name IUCN used for this species before it was formally described.";
    public static string PossibleSynonymIucnSource(long taxonId) => $"IUCN Red List (IUCN taxon ID {taxonId})";
    public const string ColName = "Name";
    public const string ColLanguage = "Language";
    public const string ColSource = "Source";
    public const string ColSynonym = "Synonym";
    /// Around the authority a source gives for a synonym, when that differs from the one shown:
    /// "Catalogue of Life (authority: Phipps, 1774)".
    public const string SourceAuthorityBefore = " (authority: ";
    public const string SourceAuthorityAfter = ")";
    public const string IucnMainName = "IUCN's main English name";
    public const string NoEnglishName = "No English common name found";
    public const string LanguageNotGiven = "Language not given";
    public static string ShowMoreLanguages(int n) => $"Show all languages ({SiteFormat.Number(n)} more)";
    public static string ShowMoreSynonyms(int n) => $"Show all synonyms ({SiteFormat.Number(n)} more)";

    public static string SourceLabel(string source) => source switch {
        "iucn" => "IUCN Red List",
        "col" => "Catalogue of Life",
        "wikidata" => "Wikidata",
        "wikipedia" => "Wikipedia",
        "wikipedia-taxobox" => "Wikipedia taxobox",
        "mdd" => "Mammal Diversity Database",
        "amphibiaweb" => "AmphibiaWeb",
        "reptiledb" => "The Reptile Database",
        "ioc" => "IOC World Bird List",
        "avilist" => "AviList",
        "itis" => "ITIS",
        "powo" => "Plants of the World Online",
        "worms" => "WoRMS",
        "japan-moe" => "Ministry of the Environment (Japan)",
        "gbif" => "GBIF Backbone Taxonomy",
        _ => source,
    };

    /// The GBIF Backbone Taxonomy as the source of a common name, with the titles of the GBIF datasets
    /// GBIF took it from: 'GBIF Backbone Taxonomy from “Checklist of Vermont Species”'. The quotation
    /// marks keep a comma in a title apart from the commas between sources.
    public static string GbifSourceLabel(IReadOnlyList<string> datasets) => datasets.Count switch {
        0 => SourceLabel("gbif"),
        1 => $"{SourceLabel("gbif")} from “{datasets[0]}”",
        _ => $"{SourceLabel("gbif")} from {string.Join(", ", datasets.Take(datasets.Count - 1).Select(d => $"“{d}”"))} and “{datasets[^1]}”",
    };

    // Taxon page: links to other sites
    public const string LinkWikipedia = "English Wikipedia article";
    public const string LinkWikipediaNone = "No English Wikipedia article found";
    public const string LinkWikidata = "Wikidata item";
    public const string LinkCol = "Catalogue of Life";
    public const string LinkWikispecies = "Wikispecies";
    public const string LinkCommons = "Wikimedia Commons";
    public const string LinkOtherDatabases = "Other databases";
    public const string LinkSprat = "SPRAT profile";
    public const string LinkSpratPlural = "SPRAT profiles";
    public const string SpratFullName = "Species Profile and Threats Database, Australian Government";
    public const string EpbcFullName = "Environment Protection and Biodiversity Conservation Act 1999";

    public const string EpbcAbbr = "EPBC Act";

    // Taxon page: data note. Before + link("About page") + after.

    // Name lookup page
    public static string LookupHeading(string name) => $"Taxa with the name “{name}”";
    public static string LookupLine(int n, string name) =>
        $"{SiteFormat.Number(n)} taxa have “{name}” as their scientific name, a common name or a synonym. Select one to see its page.";

    // Footer line 2: before + link("IUCN Red List Terms of Use") + middle + link("About page") + ".".
    public static string FooterLine2Before(string version) => $"Data from IUCN Red List version {version}, used under the ";
    public const string TermsLink = "IUCN Red List Terms of Use";
    public const string FooterLine2Middle = ", and from the other sources listed on the ";
    public const string AboutPageLink = "About page";
    public static string FooterUpdated(string date, string? apiDateRange, string? exportDate = null) => (apiDateRange, exportDate) switch {
        (null, null) => $"Data last updated on {date}.",
        (_, null) => $"Data last updated on {date}. Assessments downloaded from the IUCN Red List API {apiDateRange}.",
        (null, _) => $"Data last updated on {date}. Assessments taken from IUCN's CSV download of {exportDate}.",
        _ => $"Data last updated on {date}. Most assessments downloaded from the IUCN Red List API {apiDateRange}, and the rest taken from IUCN's CSV download of {exportDate}.",
    };

    // Error pages
    public const string NotFoundHeading = "Page not found";
    public const string NotFoundLine = "Check the address, or search for a taxon.";
    public static string TaxonNotFoundHeading(long id) => $"No taxon with IUCN ID {id}";
    public static string TaxonNotFoundLine(string version) =>
        $"This ID is not in IUCN Red List version {version}, and Species Check has no earlier assessments with this ID. Check the ID, or search for the taxon by name.";
    public const string TaxonNotFoundLineNoVersion =
        "Species Check has no assessments with this ID. Check the ID, or search for the taxon by name.";
    public const string TooManyHeading = "Too many requests";
    public const string TooManyLine = "Try again in a minute.";
    /// The wait before the limit lets this address in again, from the Retry-After header.
    public static string TooManyWait(int seconds) => seconds switch {
        <= 60 => TooManyLine,
        < 2 * 3600 => $"Try again in {(seconds + 59) / 60} minutes.",
        _ => $"Try again in {(seconds + 3599) / 3600} hours.",
    };
    public const string TooManyTaxonPages = "This address has opened more taxon and group pages than the site allows in an hour or a day.";
    /// Status line under the citation options when a live update was refused by the rate limit.
    public const string WikitextTooManyRequests = "Too many requests: the wikitext was not updated. Wait a minute, then select Update wikitext.";
    public const string ServerErrorHeading = "Server error";
    public static string ServerErrorLine(string contact) => $"Try again in a few minutes. If the error happens again, report it to {contact}.";
    public const string UnavailableHeading = "Site unavailable";
    public const string UnavailableLine = "Try again in a few minutes.";
    public static string OtherErrorHeading(int code) => $"Error {code}";

    // Fallback when Site:ContactText is not configured.
    public const string ContactFallback = "the person who runs this site";

    public const string TermsUrl = "https://www.iucnredlist.org/terms/terms-of-use";

    // About page: the data sources, their licences and their citations. The rest of the About
    // page text is in Pages/About.cshtml.
    public const string LicenceCcBy = "https://creativecommons.org/licenses/by/4.0/";
    public const string LicenceCcBySa = "https://creativecommons.org/licenses/by-sa/4.0/";
    public const string LicenceCcByNc = "https://creativecommons.org/licenses/by-nc/4.0/";
    public const string LicenceCcBy30 = "https://creativecommons.org/licenses/by/3.0/";
    public const string MddUrl = "https://www.mammaldiversity.org/";
    /// The Mammal Diversity Database's releases on Zenodo (the concept DOI, which leads to the newest).
    public const string MddDoiUrl = "https://doi.org/10.5281/zenodo.4139722";
    public const string ReptileDbUrl = "http://www.reptile-database.org/";
    /// The Reptile Database's DOI on ChecklistBank (dataset 1008), for every version.
    public const string ReptileDbDoiUrl = "https://doi.org/10.48580/d37s";
    public const string AmphibiaWebUrl = "https://amphibiaweb.org/";
    public const string IocUrl = "https://www.worldbirdnames.org/";
    public const string AviListUrl = "https://www.avilist.org/";
    public const string ItisUrl = "https://www.itis.gov/";
    public const string PowoUrl = "https://powo.science.kew.org/";
    public const string WormsUrl = "https://www.marinespecies.org/";
    public const string LicenceCc0 = "https://creativecommons.org/publicdomain/zero/1.0/";
    public const string IucnRedListUrl = "https://www.iucnredlist.org";
    public const string WikidataUrl = "https://www.wikidata.org";
    public const string WikipediaUrl = "https://www.wikipedia.org";
    public const string WikispeciesUrl = "https://species.wikimedia.org";
    public const string CatalogueOfLifeUrl = "https://www.catalogueoflife.org";
    public const string SpratUrl = "https://www.environment.gov.au/cgi-bin/sprat/public/sprat.pl";
    public const string NatureServeExplorerUrl = "https://explorer.natureserve.org/";
    public const string EcosUrl = "https://ecos.fws.gov/ecp/";
    public const string NztcsUrl = "https://nztcs.org.nz/";
    public const string SalveUrl = "https://salve.icmbio.gov.br/";
    public const string SourceCodeUrl = "https://github.com/pengowray/BeastieBot3";
    public const string CrossrefUrl = "https://www.crossref.org/documentation/retrieve-metadata/rest-api/";
    /// Crossref's licensing statement: bibliographic metadata is facts, in the public domain (CC0).
    public const string CrossrefLicenceUrl = "https://www.crossref.org/documentation/retrieve-metadata/";

    /// DOI of GBIF's copy of the IUCN checklist, used when the database has none in its meta table.
    public const string GbifChecklistDoi = "10.15468/0qnb58";
    /// The GBIF Backbone Taxonomy's DOI.
    public const string GbifBackboneDoi = "10.15468/39omei";

    public const string SpratLicensor =
        "Department of Climate Change, Energy, the Environment and Water (DCCEEW), Australian Government";

    /// About page, Version cell of Wikidata and English Wikipedia: their data comes from caches
    /// downloaded over time, so the date is the latest it can be, the day the database was built.
    public static string CachedUpTo(string date) => $"Downloaded on various dates up to {date}";

    /// About page, Version cell of Crossref: `iucn resolve-dois` checks each assessment's DOI on its
    /// own date, so the date is the newest check.
    public static string DoisCheckedUpTo(string date) => $"DOIs checked on various dates up to {date}";

    /// About page, Version cell of the IUCN Red List: the version, and where the details of the
    /// assessments come from. apiDateRange is when the API payloads were downloaded ("between 16
    /// November 2025 and 3 October 2026"); exportCount and exportDate are the assessments whose details
    /// came from the CSV export, and when it was read ("9 December 2026").
    public static string IucnVersionCell(string version, string? apiDateRange, int? exportCount, string? exportDate) {
        var text = $"Version {version}.";
        if (exportCount is { } count && exportDate is not null) {
            if (apiDateRange is not null) text += $" Details of most assessments downloaded from the IUCN Red List API {apiDateRange}.";
            return text + $" Details of {count.ToString("N0", CultureInfo.InvariantCulture)} assessments taken from IUCN's CSV download of {exportDate}.";
        }
        return apiDateRange is null ? text : text + $" Assessment details downloaded from the IUCN Red List API {apiDateRange}.";
    }

    /// About page, access date paragraph: the end of the sentence "By default, |access-date= is the
    /// date this site downloaded the details of the assessment", up to its full stop.
    public static string AccessDateSources(string? apiDateRange, string? exportDate) => exportDate is not null
        ? ": " + (apiDateRange is null ? "" : $"a date {apiDateRange} for details from the IUCN Red List API, or ")
            + $"{exportDate} for details from IUCN's CSV download"
        : " from the IUCN Red List API" + (apiDateRange is null ? "" : ", " + apiDateRange);

    /// About page, Version cell of JNCC: the date on the spreadsheet, when known, and the download date.
    public static string JnccVersionCell(string downloaded, string? fileDate) =>
        fileDate is null ? downloaded : $"Spreadsheet dated {fileDate}, downloaded on {downloaded}";
}
