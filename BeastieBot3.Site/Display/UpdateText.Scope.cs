using BeastieBot3.Site.Data;
using BeastieBot3.Site.Lists;
using BeastieBot3.Site.Update;

namespace BeastieBot3.Site.Display;

// The status update page's comparison of the taxa in the wikitext with their group (Update/ListScope.cs).

public static partial class UpdateText {
    public static string ScopeHeading(GroupRow group) => $"Comparison with {GroupList.HeadingText(group)}";

    /// "The wikitext includes 39 of the 39 species that IUCN has in Family Felidae." With categories:
    /// "... 12 of the 15 EN species ...".
    /// With an area: "... of the 1,230 species in Class Aves that IUCN records as native to Brazil."
    public static string ScopeSummary(ListScopeResult r, string? areaName = null) => r.Region is { } region
        ? $"The wikitext includes {Count(r.Species)} of the {Count(r.SpeciesInScope)} {CategoryAdjective(r.Categories)}species in {GroupList.HeadingText(r.Scope)} that IUCN has assessed for {region}."
        : areaName is null
        ? $"The wikitext includes {Count(r.Species)} of the {Count(r.SpeciesInScope)} {CategoryAdjective(r.Categories)}species that IUCN has in {GroupList.HeadingText(r.Scope)}."
        : $"The wikitext includes {Count(r.Species)} of the {Count(r.SpeciesInScope)} {CategoryAdjective(r.Categories)}species in {GroupList.HeadingText(r.Scope)} that IUCN records {AreaPhrase(r.AreaMode, areaName)}.";

    /// fromTitle: the categories were set from the title of the page loaded from Wikipedia.
    public static string ScopeCategories(ListScopeResult r, IReadOnlySet<string> categories, bool fromTitle = false) => r.CategoriesChosen
        ? fromTitle
            ? $"Only {CategoryList(categories, "and")} taxa are compared, because of the page's title. Change this in \"{CategoriesChooseLabel}\"."
            : $"Only {CategoryList(categories, "and")} taxa are compared, as chosen in \"{CategoriesChooseLabel}\"."
        : r.CategoriesFromCodes
        ? $"Only {CategoryList(categories, "and")} taxa are compared, because every status code in the wikitext is {CategoryList(categories, "or")}."
        : $"Only {CategoryList(categories, "and")} taxa are compared: the wikitext has no status codes, and {Count(r.Species)} of its {Count(r.SpeciesListed)} species are {CategoryList(categories, "or")} in their latest assessments.";

    public static string ScopeInfra(ListScopeResult r) {
        var group = GroupList.HeadingText(r.Scope);
        return r.InfraChecked
            ? $"Subspecies and varieties are compared too: the wikitext includes {Count(r.Infra)} of the {Count(r.InfraInScope)} {CategoryAdjective(r.Categories)}subspecies and varieties in {group}."
            : $"Subspecies and varieties are not compared or listed as missing: the wikitext includes only {Count(r.Infra)} of the {Count(r.InfraInScope)} in {group}.";
    }

    public const string ScopeChooseLabel = "Compare with";
    public const string ScopeChooseButton = "Compare";
    public const string CategoriesChooseLabel = "Red List categories";
    /// The category choice that leaves the categories to the codes in the wikitext.
    public const string CategoriesFromCodesOption = "From the status codes in the wikitext";

    public static string ScopePartial(ListScopeResult r, string? areaName = null) => areaName is null
        ? $"Missing taxa are not listed: the wikitext includes only {Count(r.Species)} of the {Count(r.SpeciesInScope)} {CategoryAdjective(r.Categories)}species in {GroupList.HeadingText(r.Scope)}, so it may be a regional list or a list of part of the group."
        : $"Missing taxa are not listed: the wikitext includes only {Count(r.Species)} of the {Count(r.SpeciesInScope)} {CategoryAdjective(r.Categories)}species in {GroupList.HeadingText(r.Scope)} that IUCN records {AreaPhrase(r.AreaMode, areaName)}, so it may be a list of part of the group.";
    public const string ScopeListAnywayButton = "List the missing taxa anyway";

    public static string MissingHeading(int n) => n == 1 ? "1 taxon missing from the wikitext" : $"{Count(n)} taxa missing from the wikitext";
    public const string MissingNone = "Every taxon compared is in the wikitext.";
    public static string MissingCapped(int shown, int total) => $"{Count(shown)} of the {Count(total)} missing taxa are shown.";
    public const string MissingLinesLabel = "List lines for the missing taxa (read only)";
    public const string CopyMissingAccessible = "Copy the list lines for the missing taxa";
    public const string MissingLinesHelp = "One line for each missing taxon, with {{IUCN status}} filled in. Paste each line into the right section of the list.";

    // Putting the missing species into the wikitext (ListPlacement).
    /// speciesOnly: the missing taxa are all species, so the option says "species", not "taxa".
    public static string AddMissingOption(bool speciesOnly) => $"Add the missing {(speciesOnly ? "species" : "taxa")} to the updated wikitext";
    public static string AddMissingButton(bool speciesOnly) => $"Add the missing {(speciesOnly ? "species" : "taxa")}";
    /// How the missing taxa go in, for the forms this text lists its taxa in.
    public static string AddMissingHelp(ListForms forms) {
        var parts = new List<string>();
        if (forms.ListLines) {
            parts.Add(AddMissingLines);
            parts.Add(forms.Headings ? AddMissingHeadings : AddMissingNoHeadings);
        }
        if (forms.SpeciesTables) {
            parts.Add(AddMissingSpeciesTables);
        }
        if (forms.TableRows) {
            parts.Add(AddMissingTableRows);
        }
        if (forms.InfraOnLines) {
            parts.Add(AddMissingInfra);
        }
        if (forms.ListLines || forms.SpeciesTables || forms.TableRows) {
            parts.Add(AddMissingOrder);
        }
        return string.Join(" ", parts);
    }

    public const string AddMissingLines = "Each missing species goes on a new list line next to a species of its genus, in the same format as that species' line.";
    public const string AddMissingHeadings = "A missing species with no other species of its genus listed goes on a new line under the heading of its order, family or other group. If the wikitext has no heading for that order or family, one is added beside the other order or family headings, in the same format.";
    public const string AddMissingNoHeadings = "In a list without headings, a missing species with no other species of its genus listed goes among the list lines in alphabetical order. If the list is not in alphabetical order, that species goes after the last line.";
    public const string AddMissingSpeciesTables = "A missing species gets a new {{Species table/row}} in the {{Species table}} of its genus. A genus without a {{Species table}} gets a new one next to the tables of the other genera in its family.";
    public const string AddMissingTableRows = "In ordinary wikitables, a missing species gets a new row next to a species of its genus, except in tables that use rowspan or colspan, have rows with different numbers of cells, or have no single header row at the top.";
    public const string AddMissingInfra = "A missing subspecies or variety goes on a new indented line under its species' line.";
    public const string AddMissingOrder = "New lines and rows go in alphabetical order among their neighbours, by scientific name or by common name, whichever the list is sorted by.";

    /// The headings put in for missing taxa.
    public static string NewHeadings(IReadOnlyList<string> headings) =>
        headings.Count == 1 ? $"Added 1 heading: {headings[0]}." : $"Added {Count(headings.Count)} headings: {string.Join(", ", headings)}.";

    public const string ColumnHeading = "Under heading";
    public static string NewHeadingValue(string heading) => $"{heading} (new heading)";

    public const string ColumnWhyNotAdded = "Why not added";
    public static string UnplacedReasonText(UnplacedReason reason) => reason switch {
        UnplacedReason.TableLayout => "The species of its genus are in a wikitable that uses rowspan or colspan, has rows with different numbers of cells, or has no single header row at the top.",
        UnplacedReason.SpeciesNotOnLine => "The species it belongs to is not on a list line.",
        UnplacedReason.RowLayout => "The {{Species table/row}} rows of its genus are missing a name, binomial or iucn-status parameter.",
        UnplacedReason.RemovedLine => "It would have gone next to a line that was removed from the updated wikitext.",
        _ => "No species of its genus is listed, and no heading for its order or family could be found or added.",
    };

    // Rebuilding the list (ListRebuild).
    public const string RebuildHeading = "Rebuild the whole list";
    public const string RebuildButton = "Rebuild the whole list";
    public const string RebuildOption = "Rebuild the whole list";
    /// The help under the rebuild button: RebuildHelpIntro, then a list of RebuildHelpItems, each a
    /// label in bold and its text. categories: the categories the list is of, or null for all of them.
    public const string RebuildHelpIntro = "Rebuilds the list in the updated wikitext, with each taxon's line under the heading of its group, such as its family or order.";
    public static IReadOnlyList<(string Label, string Text)> RebuildHelpItems(IReadOnlySet<string>? categories) => [
        ("Added:", "the missing taxa."),
        ("Removed:", categories is null
            ? "any heading left with no taxa under it."
            : $"the taxa now in a category other than {CategoryList(categories, "or")}, and any heading left with no taxa under it."),
        ("Kept as written:", "the other headings, the text under them, and the wording of existing lines."),
        ("Not changed:", "the introduction, and sections such as See also and References."),
    ];
    /// Under the table of missing taxa while rebuilding. infraLeftOut: the table has subspecies or
    /// varieties, and the rebuild options leave them out.
    public static string RebuildAddsMissing(bool infraLeftOut) => infraLeftOut
        ? "The rebuilt list in the updated wikitext has a line for every missing species. The missing subspecies and varieties are left out, as chosen under \"" + RebuildInfraLabel + "\" in \"" + RebuildOptionsLegend + "\"."
        : "The rebuilt list in the updated wikitext has a line for every missing taxon.";
    /// speciesOnly: the missing taxa are all species (for the name of the AddMissingButton).
    public static string RebuildRefused(RebuildRefusal refusal, int taxa, GroupRow group, bool speciesOnly) => refusal switch {
        RebuildRefusal.NotLineList => $"List not rebuilt: less than half of the Red List taxa in the wikitext are on list lines; the rest are in tables. Only lists made of list lines can be rebuilt. To add the missing taxa without rebuilding, use \"{AddMissingButton(speciesOnly)}\".",
        RebuildRefusal.Partial => $"List not rebuilt: the wikitext may be a regional list or a list of part of {GroupList.HeadingText(group)}, and a rebuild would add every missing taxon in the whole group. To rebuild it anyway, click \"{ScopeListAnywayButton}\".",
        RebuildRefusal.TooLong => $"List not rebuilt: it would have {Count(taxa)} taxa, and this page rebuilds lists of at most {Count(GroupList.MaxLines)} taxa, about the number of {{{{IUCN status}}}} templates one Wikipedia page can hold. To rebuild it, choose a smaller group under \"{ScopeChooseLabel}\" or fewer categories under \"{CategoriesChooseLabel}\".",
        _ => string.Empty,
    };
    /// One line for each count that is not 0. categories: the categories the list is of, or null.
    public static IEnumerable<string> RebuildSummary(RebuildResult r, IReadOnlySet<string>? categories, GroupRow group) {
        yield return $"The rebuilt list has {Taxa(r.Taxa.Count)}.";
        var added = r.Taxa.Count(t => t.Change == RebuildChange.Added);
        if (added > 0) {
            yield return $"Added {Count(added)} missing {(added == 1 ? "taxon" : "taxa")}.";
        }
        var moved = r.Taxa.Count(t => t.Change == RebuildChange.Moved);
        if (moved > 0) {
            yield return $"Moved {Taxa(moved)} to another heading.";
        }
        if (r.Removed.Count > 0 && categories is not null) {
            yield return $"Removed {Taxa(r.Removed.Count)} now in a category other than {CategoryList(categories, "or")}.";
        }
        if (r.DuplicateLines.Count > 0) {
            yield return r.DuplicateLines.Count == 1
                ? "Removed 1 duplicate line: a second line for a taxon already listed with the same name."
                : $"Removed {Count(r.DuplicateLines.Count)} duplicate lines: second lines for taxa already listed with the same name.";
        }
        if (r.OtherLines > 0) {
            var outside = GroupList.HeadingText(group);
            yield return r.OtherLines == 1
                ? $"Kept 1 list line for a taxon that is not compared, such as a species IUCN has not assessed, a taxon outside {outside}, or a name the site does not recognise."
                : $"Kept {Count(r.OtherLines)} list lines for taxa that are not compared, such as species IUCN has not assessed, taxa outside {outside}, and names the site does not recognise.";
        }
    }
    public static string RebuildDroppedText(string heading) => $"Text that was under the removed heading {heading}";
    public const string ColumnRebuildChange = "Change";
    public const string ColumnRebuildHeading = "Heading in rebuilt list";
    public static string RebuildChangeText(RebuiltTaxon t) => t.Change switch {
        RebuildChange.Added => "Added",
        RebuildChange.Moved => t.OldHeading is { } old ? $"Moved from heading {old}" : "Moved",
        _ => "",
    };
    public const string RebuildOptionsLegend = "Rebuild options";
    public const string RebuildHeadingsLabel = "Headings";
    public const string RebuildHeadingsAsText = "As in the wikitext";
    public const string RebuildHeadingsByRank = "A heading for each group at the ticked ranks:";
    /// Shown only while headings are by rank (site.css).
    public const string RebuildHeadingsHelp = "Headings already in the wikitext for groups at the ticked ranks are kept, with their text. Other headings above lists of taxa are removed, and their text is shown for you to copy back.";
    /// Hidden while headings are by rank, which are always alphabetical (site.css).
    public const string RebuildOrderLabel = "Sort headings";
    public const string RebuildOrderText = "As in the wikitext";
    public const string RebuildOrderIucn = "Alphabetically within each higher-level heading";
    public const string RebuildStyleLabel = "Line style";
    public const string RebuildStyleText = "As in the wikitext";
    public const string RebuildStyleSci = "Scientific name first";
    public const string RebuildStyleCommon = "Common name first";
    public const string RebuildStyleCommonOnly = "Common name only";
    public const string RebuildStyleHelp = "For added lines, and for every line when existing lines are rewritten.";
    public const string RebuildWordingLabel = "Existing lines";
    public const string RebuildWordingKeep = "Keep their wording";
    public const string RebuildWordingNew = "Rewrite in the chosen line style";
    public const string RebuildWordingHelp = "Lines indented under a taxon's line (** and : lines) are always kept as written.";
    public const string RebuildSortLabel = "Sort lines under each heading";
    public const string RebuildSortText = "As in the wikitext";
    public const string RebuildSortSci = "By scientific name";
    public const string RebuildSortCommon = "By common name";
    public const string RebuildInfraLabel = "Subspecies and varieties";
    public const string RebuildInfraText = "Listed if compared, laid out as in the wikitext";
    public const string RebuildInfraNone = "Left out";
    public const string RebuildInfraSeparate = "After the species, on their own lines under each heading";
    public const string RebuildInfraUnder = "Indented under their species' line";
    public const string RebuildApply = "Rebuild with these options";

    // Taking out the taxa now in another category (ListPlacement.Removal.cs).
    public const string RemoveButton = "Remove these taxa";
    public const string RemoveHelp = "Removes the list lines and {{Species table/row}} rows of every taxon in this table, and any heading left with no taxa under it. Afterwards, to keep a taxon, untick it and click Update statuses.";
    public static string RemoveResult(int removed, int total) => (removed, total) switch {
        (0, 1) => "Removed none of the taxa from the updated wikitext.",
        (0, _) => $"Removed none of the {Count(total)} taxa from the updated wikitext.",
        (1, 1) => "Removed the taxon from the updated wikitext.",
        _ when removed == total => $"Removed all {Count(total)} taxa from the updated wikitext.",
        _ => $"Removed {Count(removed)} of the {Count(total)} taxa from the updated wikitext.",
    };
    public const string RemoveInstruction = "To keep a taxon, untick it, then click Update statuses.";
    public const string ColumnRemove = "Remove";
    public static string RemoveCheckboxAccessible(string name) => $"Remove {name}";
    public static string KeptReasonText(KeptReason reason) => reason switch {
        KeptReason.SharesLine => "Kept: its list line also names a taxon that is not removed.",
        KeptReason.HasLinesUnder => "Kept: its list line has lines indented under it that are not removed.",
        KeptReason.DefinesReference => "Kept: its line defines a named reference (<ref name=\"...\">) that other lines use.",
        _ => "Kept: named only in a wikitable, a taxobox or prose.",
    };
    /// The headings taken out because no taxa are under them, by a removal or a rebuild.
    public static string RemovedHeadings(IReadOnlyList<string> headings) => headings.Count == 1
        ? $"Removed 1 heading that has no taxa under it in the updated wikitext: {headings[0]}."
        : $"Removed {Count(headings.Count)} headings that have no taxa under them in the updated wikitext: {string.Join(", ", headings)}.";

    public const string AddMissingPartial = "Missing taxa were not added, because this may be a regional list or a list of part of the group.";

    public static string AddMissingResult(int added, int missing) => (added, missing) switch {
        (1, 1) => "Added the missing taxon to the updated wikitext.",
        (0, 1) => "The missing taxon was not added to the updated wikitext.",
        (0, _) => $"None of the {Count(missing)} missing taxa were added to the updated wikitext.",
        _ when added == missing => $"Added all {Count(missing)} missing taxa to the updated wikitext.",
        _ => $"Added {Count(added)} of the {Count(missing)} missing taxa to the updated wikitext.",
    };

    public const string ColumnPlacedNextTo = "Added";
    public static string PlacedNextTo(bool before) => before ? "Before" : "After";
    public static string UnplacedLinesLabel(int n) =>
        n == 1 ? "List line for the 1 missing taxon that was not added (read only)" : $"List lines for the {Count(n)} missing taxa that were not added (read only)";

    /// One group of the "Compare with" list: "Family Muridae (800 species, 144 more in CoL)", or
    /// "Genus Corvus (46 species)" when the Catalogue of Life has no species IUCN does not have.
    /// colOnly is not the Catalogue of Life's total for the group, which the site does not know, so
    /// the option says "more". How many species the wikitext includes is in the comparison's own
    /// sentence once the group is chosen.
    public static string ScopeOption(GroupRow group, int colOnly = 0) => colOnly > 0
        ? $"{GroupList.HeadingText(group)} ({Count(group.SpeciesCount)} species, {Count(colOnly)} more in CoL)"
        : $"{GroupList.HeadingText(group)} ({Count(group.SpeciesCount)} species)";
    /// The line under the choices. col: an option has a "more in CoL" count.
    public static string ScopeCountsSource(bool col) => col
        ? "Species counts are from the IUCN Red List. \"More in CoL\" counts Catalogue of Life species not in the IUCN Red List."
        : "Species counts are from the IUCN Red List.";
    /// site.js runs the comparison again as soon as a choice changes, and says so in a status line.
    public const string ComparisonUpdated = "Comparison updated";
    /// After this, site.js puts the choices back to the ones the comparison on screen was made with.
    public const string ComparisonTooManyRequests = "Too many requests: the comparison was not updated. Wait a minute, then choose again.";

    // Species of the Catalogue of Life that are not in the IUCN Red List (ListScopeResult.MissingExtra).
    public const string ExtraSpeciesOption = "Also compare with Catalogue of Life species not in the IUCN Red List";
    public const string ExtraSpeciesHelp = "Most of the Catalogue of Life species added have not been assessed by IUCN. Some are fossils or hybrids, and some may be listed by IUCN under another name. Species are left out when the wikitext already names or links them, or when their name is the scientific name or a synonym of an IUCN taxon.";
    public const string ExtraSpeciesButton = "Add Catalogue of Life species to the comparison";
    public static string ExtraHeading(int n) => n == 1
        ? "1 Catalogue of Life species not in the IUCN Red List is missing from the wikitext"
        : $"{Count(n)} Catalogue of Life species not in the IUCN Red List are missing from the wikitext";
    public static string ExtraNone(GroupRow group) =>
        $"The wikitext includes every Catalogue of Life species in {GroupList.HeadingText(group)} that is not in the IUCN Red List.";
    public static string ExtraNoneExist(GroupRow group) =>
        $"The Catalogue of Life has no species in {GroupList.HeadingText(group)} that are not in the IUCN Red List.";
    public static string ExtraLinesLabel(int n) => $"List lines for the {Count(n)} missing Catalogue of Life species (read only)";
    public const string CopyExtraAccessible = "Copy the list lines for the missing Catalogue of Life species";
    public const string ExtraLinesHelp = "These lines have no {{IUCN status}}, because the species are not in the IUCN Red List. Check each species before you add it: some may be fossils or hybrids, and some may be listed by IUCN under another name.";
    public static string AddExtraResult(int added, int missing) =>
        $"Added {Count(added)} of the {Count(missing)} missing Catalogue of Life species to the updated wikitext.";

    public static string OtherCategoryHeading(int n, IReadOnlySet<string> categories) =>
        $"{Taxa(n)} now in a category other than {CategoryList(categories, "or")}";
    public static string OutsideHeading(int n, GroupRow group) =>
        $"{Taxa(n)} that IUCN places outside {GroupList.HeadingText(group)}";
    public static string DuplicatesHeading(int n) =>
        n == 1 ? "1 taxon that appears under two or more names" : $"{Count(n)} taxa that appear under two or more names";

    public const string ColumnStatusInWikitext = "Status in the wikitext";
    public const string ColumnLatestStatus = "Latest status";
    public const string ColumnLines = "Lines";
    public const string ColumnNames = "Names in the wikitext";

    public static string LineNumbers(IReadOnlyList<int> lines) => string.Join(", ", lines.Select(Count));

    private static string Taxa(int n) => n == 1 ? "1 taxon" : $"{Count(n)} taxa";

    // "EN ", "threatened (CR, EN or VU) ", "extinct (EX or EW) ", or nothing for all categories.
    private static string CategoryAdjective(IReadOnlySet<string>? categories) => categories switch {
        null => "",
        { Count: 1 } => categories.First() + " ",
        _ when categories.SetEquals(["CR", "EN", "VU"]) => "threatened (CR, EN or VU) ",
        _ when categories.SetEquals(["EX", "EW"]) => "extinct (EX or EW) ",
        _ => CategoryList(categories, "or") + " ",
    };

    // "EN"; "CR, EN and VU" or "CR, EN or VU", in the Red List's order.
    private static string CategoryList(IReadOnlySet<string> categories, string conjunction) {
        string[] order = ["EX", "CR(PE)", "CR(PEW)", "EW", "CR", "EN", "VU", "NT", "LC", "DD"];
        var ordered = categories.OrderBy(c => Array.IndexOf(order, c)).ToList();
        return ordered.Count == 1 ? ordered[0] : $"{string.Join(", ", ordered.Take(ordered.Count - 1))} {conjunction} {ordered[^1]}";
    }
}
