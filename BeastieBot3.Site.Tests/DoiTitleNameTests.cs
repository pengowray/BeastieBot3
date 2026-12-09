using BeastieBot3.Site.Data;
using BeastieBot3.Site.Pages;

namespace BeastieBot3.Site.Tests;

/// The name an assessment was published under, or the name in its DOI's title, when it differs from
/// the taxon's current name (PublishedName): under the row in the assessment tables, and in the
/// citation title on the citations page, with the current name as an option. In the fixture (all
/// made up but the polar bear's): the polar bear's 2008 DOI title has "Thalarctos maritimus" and no
/// creation date (a name in the DOI title only); the woylie's 2015 DOI was created in 2015 with
/// "Bettongia ogilbyi" (the name when published); Table 7 of 2011 prints "Bromus mollis var.
/// interruptus" for Bromus interruptus's change to EW (the name when published), and Table 7 of 2008
/// prints the Amur leopard's name without its rank marker (the same name, so nothing is shown).
public sealed class DoiTitleNameTests(SiteFactory factory) : IClassFixture<SiteFactory> {
    private readonly HttpClient _client = factory.Client();

    private const string Legend = "<legend>Name in the citation title</legend>";
    private const string DoiLaterFootnote = "From the title registered with Crossref for the assessment's DOI. IUCN created the DOI in 2015 or later, "
        + "after it published the assessment, so this may be a later name than the one the assessment was published under.";
    private const string DoiAtPublicationFootnote = "From the title registered with Crossref for the assessment's DOI, which IUCN created when it published the assessment.";

    private static List<string[]> HistoryRows(string html) => Html.TableRows(Html.Between(html, "id=\"history-heading\"", "</table>"));

    [Fact]
    public async Task HistoryTable_NameFromALaterDoi_WithItsFootnote() {
        var html = await _client.GetStringAsync($"/species/{FixtureDb.PolarBear}");
        Assert.Contains(HistoryRows(html), r => r[0] == "2008 as Thalarctos maritimus1");
        Assert.Contains(HistoryRows(html), r => r[0] == "2015 Latest");
        Assert.Contains("<span class=\"published-name\">as <span class=\"sci-name\"><i>Thalarctos maritimus</i></span>"
            + "<sup class=\"fn-ref\"><a href=\"#history-fn-1\" aria-label=\"Footnote 1\">1</a></sup>", html);
        Assert.Contains($"<li id=\"history-fn-1\" value=\"1\">{DoiLaterFootnote.Replace("'", "&#x27;")}</li>", html);
        Assert.DoesNotContain(DoiAtPublicationFootnote, Html.Text(html));
    }

    [Fact]
    public async Task HistoryTable_NameFromADoiCreatedWithTheRelease() {
        var html = await _client.GetStringAsync($"/species/{FixtureDb.Woylie}");
        Assert.Contains("as <span class=\"sci-name\"><i>Bettongia ogilbyi</i></span><sup class=\"fn-ref\">", html);
        Assert.Contains(DoiAtPublicationFootnote, Html.Text(html));
        Assert.DoesNotContain(DoiLaterFootnote, Html.Text(html));
    }

    [Fact]
    public async Task HistoryTable_NameFromTable7_SharesTheTablesFootnoteWithTheReason() {
        var html = await _client.GetStringAsync($"/species/{FixtureDb.Bromus}");
        var row = HistoryRows(html).Single(r => r[0].StartsWith("2011", StringComparison.Ordinal));
        Assert.Equal("2011 Latest as Bromus mollis var. interruptus1", row[0]);
        Assert.Equal("Genuine status change (G)1", row[2]);
        Assert.Single(System.Text.RegularExpressions.Regex.Matches(html, "<li id=\"history-fn-"));
        Assert.Contains("<li id=\"history-fn-1\" value=\"1\">From <a href=\"https://example.org/2011_RL_Stats_Table_7.pdf\">", html);
    }

    [Fact]
    public async Task HistoryTable_NothingForTheSameNameOrNoName() {
        // Table 7 prints the Amur leopard's name without "ssp.": the same name.
        foreach (var id in new[] { FixtureDb.AmurLeopard, FixtureDb.Tiger }) {
            var html = await _client.GetStringAsync($"/species/{id}");
            Assert.DoesNotContain("published-name", html);
            Assert.DoesNotContain("From the title registered with Crossref", html);
        }
    }

    [Fact]
    public async Task Citation_UsesTheDoiTitleNameByDefault_AndOffersTheCurrentName() {
        var html = await _client.GetStringAsync($"/species/{FixtureDb.PolarBear}/wikitext?assessment={FixtureDb.PolarBear2008}");
        Assert.Contains("|title=''Thalarctos maritimus'' |volume=2008", Html.Textarea(html, "wikitext-cite"));
        Assert.Contains(Legend, html);
        Assert.Contains("<input type=\"radio\" name=\"titlename\" value=\"doi\" checked=\"checked\" aria-describedby=\"titlename-help\"> Name in DOI title (<span class=\"sci-name\"><i>Thalarctos maritimus</i></span>)</label>", html);
        Assert.Contains("<input type=\"radio\" name=\"titlename\" value=\"current\" aria-describedby=\"titlename-help\"> Current name (<span class=\"sci-name\"><i>Ursus maritimus</i></span>)</label>", html);
        // The fixture's DOI has no creation date, so the help gives no years.
        Assert.Contains("The DOI was created more than a year after the assessment was published, and the title has the name IUCN used when the DOI was created. "
            + "That name may differ from the name this assessment was published under. "
            + "Current name: the name IUCN's own citations now use for every assessment, including older assessments.", Html.Text(html));

        var current = await _client.GetStringAsync($"/species/{FixtureDb.PolarBear}/wikitext?assessment={FixtureDb.PolarBear2008}&titlename=current");
        Assert.Contains("|title=''Ursus maritimus'' |volume=2008", Html.Textarea(current, "wikitext-cite"));
        Assert.Contains("<input type=\"radio\" name=\"titlename\" value=\"current\" checked=\"checked\"", current);
    }

    [Fact]
    public async Task Citation_UsesTheNameWhenPublished() {
        var html = await _client.GetStringAsync($"/species/{FixtureDb.Bromus}/wikitext");
        Assert.Contains("|title=''Bromus mollis'' var. ''interruptus'' |volume=2011", Html.Textarea(html, "wikitext-cite"));
        Assert.Contains("> Name when published (<span class=\"sci-name\"><i>Bromus mollis</i> var. <i>interruptus</i></span>)</label>", html);
        Assert.Contains("Name when published: the scientific name this assessment was published under, from IUCN's summary statistics Table 7 "
            + "or the title registered with Crossref for this assessment's DOI.", Html.Text(html));
        var current = await _client.GetStringAsync($"/species/{FixtureDb.Bromus}/wikitext?titlename=current");
        Assert.Contains("|title=''Bromus interruptus'' |volume=2011", Html.Textarea(current, "wikitext-cite"));
    }

    [Fact]
    public async Task Citation_NoOptionWhenTheNamesAgree_ButTheChoiceIsKept() {
        var latest = await _client.GetStringAsync($"/species/{FixtureDb.PolarBear}/wikitext");
        Assert.DoesNotContain(Legend, latest);
        Assert.DoesNotContain("name=\"titlename\"", latest);
        Assert.Contains("|title=''Ursus maritimus''", Html.Textarea(latest, "wikitext-cite"));

        var kept = await _client.GetStringAsync($"/species/{FixtureDb.PolarBear}/wikitext?titlename=current");
        Assert.DoesNotContain(Legend, kept);
        Assert.Contains("<input type=\"hidden\" name=\"titlename\" value=\"current\">", kept);
        Assert.Contains($"href=\"/species/22823/wikitext?assessment={FixtureDb.PolarBear2008}&amp;titlename=current#wikitext\"", kept);
    }

    [Fact]
    public async Task ReferencePageAddressWithTheOption_GoesToTheCitationsPage() {
        var response = await _client.GetAsync($"/species/{FixtureDb.PolarBear}?titlename=current");
        Assert.Equal(System.Net.HttpStatusCode.Redirect, response.StatusCode);
        Assert.Equal($"/species/{FixtureDb.PolarBear}/wikitext?titlename=current", response.Headers.Location?.OriginalString);
    }

    [Fact]
    public async Task OtherWikipedias_UseTheNameToo() {
        var zh = await _client.GetStringAsync($"/species/{FixtureDb.PolarBear}/wikitext?assessment={FixtureDb.PolarBear2008}&wiki=zh");
        Assert.Contains("|title=''Thalarctos maritimus''", Html.Textarea(zh, "wikitext-cite"));
        Assert.Contains(Legend, zh);
        var zhCurrent = await _client.GetStringAsync($"/species/{FixtureDb.PolarBear}/wikitext?assessment={FixtureDb.PolarBear2008}&wiki=zh&titlename=current");
        Assert.Contains("|title=''Ursus maritimus''", Html.Textarea(zhCurrent, "wikitext-cite"));
    }
}

/// IUCN synonyms that are the scientific name of another taxon in the release, in the Names section.
/// In the fixture, Platanista minor lists Platanista gangetica as a synonym, and Platanista gangetica
/// is a taxon in the release.
public sealed class SynonymTaxaTests(SiteFactory factory) : IClassFixture<SiteFactory> {
    private readonly HttpClient _client = factory.Client();

    [Fact]
    public async Task SynonymThatIsAnotherTaxonsName_LinksToIt() {
        var html = await _client.GetStringAsync($"/species/{FixtureDb.Minor}");
        var table = Html.Between(html, "<table class=\"names-table synonyms-table\">", "</table>");
        Assert.Contains($"<div class=\"match-note\">Also the scientific name of <a href=\"/species/{FixtureDb.Gangetica}\">IUCN taxon ID {FixtureDb.Gangetica}</a></div>", table);
        Assert.DoesNotContain("listed-as-synonym", html);
    }

    [Fact]
    public async Task TaxonWhoseNameIsAnotherTaxonsSynonym_SaysSo() {
        var html = await _client.GetStringAsync($"/species/{FixtureDb.Gangetica}");
        var names = Html.Between(html, "<h2 id=\"names-heading\">", "</section>");
        Assert.Contains("<h3>Synonyms</h3>", names);
        Assert.Contains($"<p class=\"names-intro listed-as-synonym\">IUCN lists <span class=\"sci-name\"><i>Platanista gangetica</i></span> as a synonym of <a href=\"/species/{FixtureDb.Minor}\" class=\"sci-name\"><i>Platanista minor</i></a>.</p>", names);
    }

    [Fact]
    public async Task OldIdsPage_HasNoSynonymLinks() {
        // An old id's links are in its combined history.
        var html = await _client.GetStringAsync($"/species/{FixtureDb.GangeticaOld}");
        Assert.DoesNotContain("listed-as-synonym", html);
    }
}

public sealed class RankMarkerKeysTests {
    [Fact]
    public void Trinomial_GetsTheMarkedForms() {
        Assert.Equal(["sarotherodon tournieri liberiensis", "sarotherodon tournieri ssp. liberiensis",
            "sarotherodon tournieri subsp. liberiensis", "sarotherodon tournieri var. liberiensis"],
            Data.RankMarkerKeys.For("Sarotherodon tournieri liberiensis"));
    }

    [Fact]
    public void MarkedName_GetsTheUnmarkedAndOtherMarkedForms() {
        Assert.Equal(["cebuella pygmaea ssp. pygmaea", "cebuella pygmaea pygmaea", "cebuella pygmaea subsp. pygmaea", "cebuella pygmaea var. pygmaea"],
            Data.RankMarkerKeys.For("Cebuella pygmaea ssp. pygmaea"));
    }

    [Theory]
    [InlineData("Ursus maritimus")]
    [InlineData("Acipenser nudiventris Caspian Sea subpopulation")]
    [InlineData("Notogomphus sp. nov. 'gorilla'")]
    public void OtherNames_AreTheirOwnKey(string name) {
        Assert.Equal([BeastieBot3.Shared.SiteData.SiteNameKey.Fold(name)], Data.RankMarkerKeys.For(name));
    }
}

/// "Named in IUCN's taxonomic notes" (notes_name). In the fixture (made up): Platanista gangetica's
/// notes name Platanista minor as "Platanista gangetica minor" and "Indus River Dolphins", the
/// subspecies "P. g. gangetica" that only other sources list, and "P. indi", which no source has;
/// Platanista minor's name Platanista gangetica; and the old id 41758's 2012 and 1996 notes name
/// Platanista minor (1996 by its old name).
public sealed class NotesTaxaPageTests(SiteFactory factory) : IClassFixture<SiteFactory> {
    private readonly HttpClient _client = factory.Client();

    private static string Section(string html) => Html.Between(html, "<h3 id=\"notes-taxa\">", "</section>");

    [Fact]
    public async Task ListsTheNamedTaxa_WithTheYearsAndTheNamesTheNotesUse() {
        var html = await _client.GetStringAsync($"/species/{FixtureDb.Gangetica}");
        var section = Section(html);
        Assert.Contains("Named in IUCN's taxonomic notes", Html.Text(html));
        Assert.Contains("This list shows the other species, subspecies and varieties named in the taxonomic notes of the global assessments of "
            + "<span class=\"sci-name\"><i>Platanista gangetica</i></span>. This site found the names automatically, by searching the notes for "
            + "scientific names and English common names from IUCN Red List version 2026-1, the Catalogue of Life, Wikidata and the other sources "
            + "this site uses. The search misses some names, and a few entries may be wrong. To see what the notes say about a name, follow the "
            + "year link in its entry and read the notes on the IUCN Red List website.", section);
        Assert.Contains($"<a href=\"/species/{FixtureDb.Minor}\"><i>Platanista minor</i></a>", section);
        Assert.Contains($"<div class=\"match-note notes-assessments\">In the notes of the <a href=\"https://www.iucnredlist.org/species/{FixtureDb.Gangetica}/{FixtureDb.GangeticaLatest}\">2022</a> global assessment</div>", section);
        // One entry for Platanista minor, with its old name and the common name the notes use.
        Assert.Contains("<div class=\"match-note\">Written in the notes as: <i>Platanista gangetica minor</i>, Indus River Dolphins</div>", section);
        Assert.Equal(3, System.Text.RegularExpressions.Regex.Matches(section, "<li ").Count);
    }

    [Fact]
    public async Task ASubspeciesFromAnotherSource_AndANameNoSourceHas() {
        var section = Section(await _client.GetStringAsync($"/species/{FixtureDb.Gangetica}"));
        Assert.Contains("<span class=\"no-global\">No Red List entry</span>", section);
        Assert.Contains("<span class=\"sci-name\"><i>Platanista gangetica gangetica</i></span>", section);
        Assert.Contains($"<div class=\"match-note\">Listed under <span class=\"sci-name\"><i>Platanista gangetica</i></span> by a source other than the IUCN Red List</div>", section);
        Assert.Contains("<div class=\"match-note\">Written in the notes as: <i>P. g. gangetica</i></div>", section);
        Assert.Contains("<span class=\"no-global\">Not in any source</span>", section);
        Assert.Contains("<span class=\"sci-name\"><i>Platanista indi</i></span>", section);
        Assert.Contains("<div class=\"match-note\">Written in the notes as: <i>P. indi</i></div>", section);
        // Three entries: the sort choice is offered.
        Assert.Contains("<select name=\"notes-sort\">", section);
    }

    [Fact]
    public async Task NoNameNote_WhenTheNotesUseTheTaxonsOwnName() {
        var section = Section(await _client.GetStringAsync($"/species/{FixtureDb.Minor}"));
        Assert.Contains($"<a href=\"/species/{FixtureDb.Gangetica}\"><i>Platanista gangetica</i></a>", section);
        Assert.DoesNotContain("Written in the notes as", section);
        // One taxon from one assessment: nothing to sort or group.
        Assert.DoesNotContain("data-notes-choices", section);
    }

    [Fact]
    public async Task OldId_EveryAssessment_WithTheChoices() {
        var html = await _client.GetStringAsync($"/species/{FixtureDb.GangeticaOld}");
        var section = Section(html);
        // One entry, with both years, newest first, and the name the notes used.
        Assert.Single(System.Text.RegularExpressions.Regex.Matches(Html.Between(section, "data-notes-view=\"taxon\"", "</ul>"), "<li "));
        Assert.Contains($"In the notes of the <a href=\"https://www.iucnredlist.org/species/{FixtureDb.GangeticaOld}/{FixtureDb.GangeticaOld2012}\">2012</a>"
            + $" and <a href=\"https://www.iucnredlist.org/species/{FixtureDb.GangeticaOld}/{FixtureDb.GangeticaOld1996}\">1996</a> global assessments", section);
        Assert.Contains("Written in the notes as: <i>Platanista gangetica minor</i>", section);
        // The choices, hidden until site.js shows them, and the lists by assessment, hidden.
        Assert.Contains("<div class=\"notes-taxa-choices\" data-notes-choices hidden>", section);
        Assert.Contains("<select name=\"notes-group\">", section);
        // One taxon: nothing to sort.
        Assert.DoesNotContain("notes-sort", section);
        Assert.Contains("<div data-notes-view=\"assessment\" hidden>", section);
        Assert.Contains($"<h4 class=\"notes-assessment\"><a href=\"https://www.iucnredlist.org/species/{FixtureDb.GangeticaOld}/{FixtureDb.GangeticaOld2012}\">2012</a> global assessment</h4>", section);
        Assert.True(Html.IndexOf(section, ">2012</a> global assessment</h4>") < Html.IndexOf(section, ">1996</a> global assessment</h4>"));
    }

    [Fact]
    public async Task NoSection_WhenTheNotesNameNoOtherTaxon() {
        var html = await _client.GetStringAsync($"/species/{FixtureDb.PolarBear}");
        Assert.DoesNotContain("notes-taxa", html);
        Assert.DoesNotContain("Named in IUCN's taxonomic notes", html);
    }
}

public sealed class NotesTaxaModelTests {
    private static TaxonSummary T(long id, string name, string? category = "LC", bool pe = false) => new(id, name, null, "species", null, category, pe, false);
    private static NotesNameRow Row(TaxonSummary taxon, string written, long assessment, int year, string match = "taxon") =>
        new(taxon, null, taxon.ScientificName, written, "scientific", match, assessment, year);

    [Fact]
    public void Build_OneEntryPerTaxon_NewestFirst_AndSameYearAssessmentsMerged() {
        var a = T(1, "Alpha alpha");
        var b = T(2, "Beta beta");
        var notes = NotesTaxa.Build(9, [
            Row(b, "Beta beta", 30, 2021), Row(a, "Alpha alpha", 30, 2021),   // the amended 2021 assessment
            Row(a, "A. alpha", 29, 2021),                                        // the one it replaced
            Row(a, "Alpha alfa", 10, 2008, "iucn-synonym"),
        ]);
        Assert.Equal([2L, 1L], notes.ByTaxon.Select(e => e.Taxon!.TaxonId));
        var alpha = notes.ByTaxon[1];
        Assert.Equal([(30L, (int?)2021), (10L, 2008)], alpha.Assessments.Select(x => (x.AssessmentId, x.Year)));
        // The taxon's own name is not repeated; the other names are, each once.
        Assert.Equal(["A. alpha", "Alpha alfa"], alpha.NamesInNotes.Select(n => n.Text));
        Assert.Equal([2021, 2008], notes.ByAssessment.Select(g => g.Assessment.Year ?? 0));
        Assert.Equal([2L, 1L], notes.ByAssessment[0].Entries.Select(e => e.Taxon!.TaxonId));
        Assert.Equal(["Alpha alfa"], notes.ByAssessment[1].Entries[0].NamesInNotes.Select(n => n.Text));
        Assert.True(notes.OffersGrouping);
        Assert.False(notes.OffersSorting);
    }

    [Fact]
    public void Build_EntriesThatAreNotTaxaInTheRelease() {
        var species = T(1, "Alpha alpha", "EN");
        var extra = new Lists.ExtraSpeciesRow(7, false, true, "Alpha gamma", null, "Alpha", "gamma", "ANIMALIA", null, "Q7", "Gamma Alpha", null, 1, 1, null);
        var notes = NotesTaxa.Build(9, [
            new(species, null, "Alpha alpha beta", "A. a. beta", "scientific", "subspecies", 30, 2021),
            new(null, 7, "Alpha gamma", "A. gamma", "scientific", "extra", 30, 2021),
            new(null, 7, "Gamma Alpha", "Gamma Alphas", "common", "common", 30, 2021),
            new(null, null, "Alpha delta", "A. delta", "scientific", "none", 30, 2021),
            new(null, 8, "Alpha epsilon", "A. epsilon", "scientific", "extra", 30, 2021),   // its extra species is not in the database
        ], new Dictionary<int, Lists.ExtraSpeciesRow> { [7] = extra });
        Assert.Equal([NotesEntryKind.Infraspecific, NotesEntryKind.Extra, NotesEntryKind.NotFound], notes.ByTaxon.Select(e => e.Kind));
        Assert.Equal(["Alpha alpha beta", "Alpha gamma", "Alpha delta"], notes.ByTaxon.Select(e => e.Name));
        Assert.Equal([("A. gamma", false), ("Gamma Alphas", true)], notes.ByTaxon[1].NamesInNotes.Select(n => (n.Text, n.IsCommon)));
        // After every category in the sort by category.
        Assert.All(notes.ByTaxon, e => Assert.Equal(25, e.CategoryRank));
    }

    [Theory]
    [InlineData("EX", false, 0)]
    [InlineData("CR", true, 6)]
    [InlineData("CR", false, 8)]
    [InlineData("LR/nt", false, 15)]
    [InlineData("LR/lc", false, 18)]
    [InlineData("NE", false, 24)]
    [InlineData(null, false, 24)]
    public void CategoryRank(string? category, bool pe, int rank) => Assert.Equal(rank, NotesTaxa.CategoryRank(category, pe, false));
}

/// The latest assessment's generation length and the taxon's Red List Authority, in the facts of the
/// taxon page. In the fixture, the polar bear's latest assessment has a generation length of 11.5
/// years and its Red List Authority is the IUCN SSC Polar Bear Specialist Group.
public sealed class AssessmentFactsTests(SiteFactory factory) : IClassFixture<SiteFactory> {
    private readonly HttpClient _client = factory.Client();

    [Fact]
    public async Task TaxonPage_ShowsGenerationLengthAndRedListAuthority() {
        var html = await _client.GetStringAsync($"/species/{FixtureDb.PolarBear}");
        var facts = Html.Between(html, "<dl class=\"facts\">", "</dl>");
        Assert.Contains("<dt>Generation length</dt>", facts);
        Assert.Contains("<dd>11.5 years</dd>", facts);
        Assert.Contains("<dt>Red List Authority</dt>", facts);
        Assert.Contains("<a href=\"http://pbsg.npolar.no/\">IUCN SSC Polar Bear Specialist Group</a>", facts);
        // Generation length comes after the population trend.
        Assert.True(Html.IndexOf(facts, "Population trend") < Html.IndexOf(facts, "Generation length"));
    }

    [Fact]
    public async Task TaxonPage_NeitherWhenNotGiven() {
        var facts = Html.Between(await _client.GetStringAsync($"/species/{FixtureDb.Tiger}"), "<dl class=\"facts\">", "</dl>");
        Assert.DoesNotContain("Generation length", facts);
        Assert.DoesNotContain("Red List Authorit", facts);
    }

    [Theory]
    [InlineData("6.5", "6.5 years")]
    [InlineData("1", "1 year")]
    [InlineData("10-15", "10\u201315 years")]
    [InlineData("10 - 15", "10\u201315 years")]
    [InlineData("10-200,60", "10\u2013200 years (best estimate 60)")]
    [InlineData("28-54,40-41", "28\u201354 years (best estimate 40\u201341)")]
    [InlineData("<10years", "<10years")]
    [InlineData("10 years", "10 years")]
    [InlineData("Unknown", null)]
    [InlineData(" ", null)]
    [InlineData(null, null)]
    public void GenerationLength_Display(string? value, string? shown) => Assert.Equal(shown, Display.GenerationLength.Display(value));
}
