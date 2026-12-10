using BeastieBot3.Site.Update;

namespace BeastieBot3.Site.Display;

/// Strings of the status update page (/update). The three results are named the same way in the
/// summary, the report table and the notes: "changed", "already up to date", "left as is".
public static partial class UpdateText {
    public const string Heading = "Update IUCN statuses";

    /// The link on the home page.
    public const string HomeLink = "Update the IUCN statuses in an article or list";

    public static string Intro(string? version) =>
        "Paste the wikitext of an article or list, or the address of its English Wikipedia page. This page returns the same wikitext with the IUCN statuses updated to match the latest global assessments"
        + (version is null ? "." : $" in IUCN Red List version {version}.")
        + " All other text is returned unchanged.";

    public const string IntroItemsLabel = "Updated items:";
    /// The summary of the introduction, closed once a result is shown.
    public const string IntroSummary = "What this page updates";

    public const string IntroTemplatesTitle = "{{IUCN status}} templates with an IUCN taxon ID";
    public const string IntroTemplates = ", such as {{IUCN status|EN|4828/21289898|1|year=2015}}: the code, the IUCN taxon ID and assessment ID, and the year. EX and EW have no year, so the year is removed. An old IUCN taxon ID is changed to the current taxon ID.";

    public const string IntroTablesTitle = "Status columns in wikitables";
    public const string IntroTables = ": cells that contain only a code (\"EN\", \"LR/nt\") or {{IUCN status|EN}}, in a column with \"IUCN\", \"Red List\" or \"status\" in its heading. Status columns named for other lists, such as EPBC or CITES, are not changed. The taxon is found by the scientific name in the same row.";

    public const string IntroTaxoboxesTitle = "Taxoboxes with a status parameter";
    public const string IntroTaxoboxes = ": status, status_system, and the {{cite iucn}} in status_ref when it cites an older assessment. The taxon is found by the taxobox's scientific name.";

    public const string IntroListsTitle = "{{IUCN status}} on list lines";
    public const string IntroLists = ", such as * [[Aye-aye]], ''Daubentonia madagascariensis'' {{IUCN status|EN}}: the code. The taxon is found by the scientific name earlier on the line.";

    public const string IntroSpeciesTablesTitle = "Species tables";
    public const string IntroSpeciesTables = ": the iucn-status and direction parameters of {{Species table/row}}. The direction parameter is set to the latest assessment's population trend, such as {{decrease|Population declining}}, and any reference after it is kept. The population parameter is not changed: when it differs from the number of mature individuals in the latest assessment, the row is listed under \"Population differences\" after the \"Items found\" table. The range, size, habitat and diet parameters are not checked. The taxon is found by the row's binomial, with the genus from the {{Species table}} above it.";

    public static string IntroLimits(int maxItems) =>
        $"Limits: 2 MB of text and {Count(maxItems)} items. Items after the first {Count(maxItems)} are left as they are.";

    public const string InputLabel = "Wikitext, or the address of an English Wikipedia page";
    public const string Submit = "Update statuses";
    public const string NotSaved = "Species Check does not save your text or edit Wikipedia. Copy the updated wikitext back into the article yourself.";

    public const string OptionsLegend = "Also change";
    public const string OptionPossiblyExtinct = "CR to CR(PE) or CR(PEW) in table cells and species tables, for possibly extinct taxa";
    public const string OptionIds = "Add the IUCN taxon ID and assessment ID to {{IUCN status}} templates that lack them";
    public const string OptionYear = "Add year= to {{IUCN status}} templates that have no year";
    public const string OptionCitations = "Replace {{cite iucn}} citations of older assessments with citations of the latest ones";
    public const string OptionCiteQ = "Use {{cite Q}} instead of {{cite iucn}} in replaced citations when the latest assessment has a Wikidata item";
    public const string OptionCommonNames = "Match common names: when no scientific name in an item matches IUCN's, find the taxon by its English common name, if only one taxon has that name";

    public const string AddOptionsLegend = "Also add statuses";
    public const string OptionAddToListLines = "Add {{IUCN status}} after the scientific name on list lines that have no status";
    public const string OptionAddStatusColumns = "Add a status column after the scientific name column in tables that have no status column";
    public const string OptionAtLineEnd = "Put the added status at the end of the list line, before any references or footnotes, instead of after the scientific name";
    public const string OptionAddReferences = "Add a reference to the latest assessment after each added status";
    public const string OptionAddReferencesHelp = "Reuses a named reference in the wikitext that already cites the latest assessment. Otherwise adds a new <ref> with {{cite iucn}}, or with {{cite Q}} when the {{cite Q}} option is ticked.";
    public const string OptionColumnHeader = "Heading for the added status column:";
    public const string ColumnChosen = "Add a status column to this table";
    public const string OptionAddSummary = "Add an {{IUCN statuses}} box with the number of species in each category, to a list of species table rows that has none";

    public const string AddOptionsHelp = "The template goes after the scientific name and any authority in brackets, on list lines (* or #) that name one IUCN taxon. A column is added only to tables with one header row at the top, the same number of cells in every row, and no rowspan or colspan.";

    // Offers above the result, shown when an option that is off would change items.
    public static string OfferPossiblyExtinct(int n) =>
        n == 1 ? "1 table cell or species table row was kept as CR, although the taxon's latest assessment is CR(PE) or CR(PEW)." : $"{Count(n)} table cells or species table rows were kept as CR, although each taxon's latest assessment is CR(PE) or CR(PEW).";
    public const string OfferPossiblyExtinctButton = "Use CR(PE) and CR(PEW)";
    public static string OfferIds(int n) =>
        n == 1 ? "1 {{IUCN status}} template has no IUCN IDs." : $"{Count(n)} {{{{IUCN status}}}} templates have no IUCN IDs.";
    public const string OfferIdsButton = "Add IDs";
    public static string OfferAssessmentIds(int n) =>
        n == 1 ? "1 {{IUCN status}} template has an IUCN taxon ID but no assessment ID." : $"{Count(n)} {{{{IUCN status}}}} templates have an IUCN taxon ID but no assessment ID.";
    public static string OfferYear(int n) =>
        n == 1 ? "1 {{IUCN status}} template has no year." : $"{Count(n)} {{{{IUCN status}}}} templates have no year.";
    public const string OfferYearButton = "Add years";
    public static string OfferCitations(int n) =>
        n == 1 ? "1 {{cite iucn}} cites an older assessment." : $"{Count(n)} {{{{cite iucn}}}} citations cite older assessments.";
    public const string OfferCitationsButton = "Replace citations";
    public static string OfferCommonNames(int n) =>
        n == 1 ? "1 item was left as is because its taxon was not found by scientific name. Its English common name matches one taxon."
            : $"{Count(n)} items were left as is because their taxa were not found by scientific name. Their English common names each match one taxon.";
    public const string OfferCommonNamesButton = "Match common names";
    public static string OfferListLines(int n) =>
        n == 1 ? "1 list line names an IUCN taxon and has no status." : $"{Count(n)} list lines name an IUCN taxon and have no status.";
    public const string OfferListLinesButton = "Add statuses to list lines";
    public static string OfferStatusColumns(int n) =>
        n == 1 ? "1 table lists IUCN taxa and has no status column." : $"{Count(n)} tables list IUCN taxa and have no status column.";
    public static string OfferStatusColumnsButton(int n) => n == 1 ? "Add status column" : "Add status columns";
    public const string OfferSummary = "The wikitext has {{Species table/row}} templates and no {{IUCN statuses}} box.";
    public const string OfferSummaryButton = "Add the box";

    public const string ResultHeading = "Result";

    public const string EditSummaryLabel = "Edit summary";
    public const string CopyEditSummaryAccessible = "Copy edit summary";
    public const string EditSummaryHelp = "A starting point for the edit summary on Wikipedia. Check it before you save.";
    public const string EditSummaryCredit = "assisted by species.pengowray.com";
    public const string EditSummaryStatusesUpdated = "{{IUCN statuses}} counts updated";
    public const string EditSummaryStatusesAdded = "{{IUCN statuses}} added";

    public const string OutputLabel = "Updated wikitext (read only)";
    public const string CopyOutputAccessible = "Copy updated wikitext";
    public const string NoChanges = "No items were changed. The updated wikitext is the same as the text you pasted.";

    /// missing: the text has list lines or tables with no status, which the offers below list.
    public static string Summary(int changed, int current, int left, bool missing = false) {
        var total = changed + current + left;
        if (total == 0 && missing) {
            return "No IUCN statuses found.";
        }
        if (total == 0) {
            return "No IUCN statuses found. This page looks for {{IUCN status}} templates, status columns in wikitables, and taxoboxes with a status parameter.";
        }
        return $"{Items(total)} found: {Count(changed)} changed, {Count(current)} already up to date, {Count(left)} left as is.";
    }

    /// The summary when more items were found than are checked.
    public static string SummaryCapped(int maxItems, int changed, int current, int left, int rest) =>
        $"More than {Count(maxItems)} items found. The first {Count(changed + current + left)} were checked: {Count(changed)} changed, "
        + $"{Count(current)} already up to date, {Count(left)} left as is. The other {Items(rest)} {(rest == 1 ? "was" : "were")} not checked and "
        + $"{(rest == 1 ? "is" : "are")} unchanged. To update them, paste the rest of the text separately.";

    public const string ErrorEmpty = "No text to update. Paste the wikitext of an article or list.";
    public const string ErrorTooLarge = "Text too large: the limit is 2 MB. Split the text into parts and update each part separately.";
    public const string ErrorUnreadable = "Could not read the form. Reload the page and paste the text again.";

    public const string ReportHeading = "Items found";
    public const string FilterLegend = "Show:";
    public static string FilterChanged(int n) => $"Changed ({Count(n)})";
    public static string FilterCurrent(int n) => $"Already up to date ({Count(n)})";
    public static string FilterLeft(int n) => $"Left as is ({Count(n)})";
    public static string FilterAll(int n) => $"All items ({Count(n)})";
    public const string ColumnLine = "Line";
    public const string ColumnResult = "Result";
    public const string ColumnItem = "Item";
    public const string ColumnBefore = "Before";
    public const string ColumnAfter = "After";
    public const string ColumnTaxon = "Taxon";
    public const string ColumnNotes = "Notes";

    public const string PopulationHeading = "Population differences";
    public const string PopulationIntro = "The population parameter cannot be updated reliably by this page, because IUCN often gives a band such as 2,500\u20139,999 or a best estimate with a range. Check these rows by hand: their population differs from the number of mature individuals in the latest global assessment.";
    public const string PopulationKey = "\"" + ColumnPopulationIucn + "\" shows the number as IUCN publishes it, with the year the assessment was published in brackets. U means unknown. A part after a comma is a best estimate, as in 500000-999999,800000, or a second range, as in 2500-9999,2500-5000.";
    public const string ColumnPopulationNow = "Population in your wikitext";
    public const string ColumnPopulationIucn = "IUCN mature individuals";
    public const string ColumnPopulationSuggested = "Suggested population";

    public static string PopulationIucnValue(string value, int? year) => year is { } y ? $"{value} ({y})" : value;

    private static string Count(int n) => SiteFormat.Number(n);

    private static string Items(int n) => n == 1 ? "1 item" : $"{Count(n)} items";

    // The example on the page before any text is sent (_UpdateExample).
    public const string ExampleHeading = "What this page updates";
    public const string ExampleBecomes = "becomes";
    public const string ExampleListLine = "Lists";
    public const string ExampleListLineText = "Giant panda";
    public const string ExampleTaxobox = "Taxoboxes";
    public const string ExampleTaxoboxText = "Conservation status";
    public const string ExampleSpeciesTable = "Species tables";
    public const string ExampleSpeciesTableText = "Kerivoula crypta";
    public const string ExampleSummaryBox = "{{IUCN statuses}} boxes";
    public const string ExampleSummaryBoxText = "Category counts are recounted from the updated statuses.";
    public const string ExampleMore = "This page also replaces the {{cite iucn}} in a taxobox's status_ref when it cites an older assessment, and updates status cells in wikitable columns whose heading has \"IUCN\", \"Red List\" or \"status\".";
    public const string SettingsSummary = "Options";
}
