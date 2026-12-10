using BeastieBot3.SiteBuild;
using BeastieBot3.SiteBuild.ExtraSpecies;

namespace BeastieBot3.Tests.SiteBuild;

// The names read from taxonomic notes (TaxonomicNotesNames) and what they are found to be
// (SiteNotesNames), for notes_name. The notes text below is made up, in the form IUCN writes it,
// except the Sei Whale's, which is the markup of IUCN's 2018 assessment.
public class NotesTaxaTests {
    [Fact]
    public void Read_WholeNamesAndAbbreviations_InOrder() {
        const string notes = "In 1940, Lönnberg described the subspecies <i>Cebuella pygmaea niveiventris</i> from Lago Ipixuna. "
            + "The ventral surface of <i>C. p. pygmaea</i> is ochraceous. Evidence for <i>C. p. niveiventris</i>.<br>"
            + "Other names: <i>Callithrix pygmaea</i>, <i>Callithrix (Cebuella) pygmaea</i>; see <i>et al.</i> and <em>C. niveiventris</em>.";
        var names = TaxonomicNotesNames.Read(notes, "Cebuella", "pygmaea");
        Assert.Equal([
            ("Cebuella pygmaea niveiventris", "Cebuella pygmaea niveiventris"),
            ("C. p. pygmaea", "Cebuella pygmaea pygmaea"),
            ("Callithrix pygmaea", "Callithrix pygmaea"),
            // The latest full genus with the initial C is Callithrix by now.
            ("C. niveiventris", "Callithrix niveiventris"),
        ], names.Select(n => (n.Written, n.Full)));
        Assert.All(names, n => Assert.True(n.Sure));
    }

    [Fact]
    public void Read_AbbreviationBeforeAnyWholeName_UsesTheTaxonsOwnGenus() {
        var names = TaxonomicNotesNames.Read("Formerly treated as a subspecies of <i>P. gangetica</i>.", "Platanista", "minor");
        Assert.Equal("Platanista gangetica", Assert.Single(names).Full);
    }

    [Fact]
    public void Read_KeepsTheWrittenOutForm_OfANameAlsoAbbreviated() {
        var names = TaxonomicNotesNames.Read("<i>C. p. niveiventris</i> and later <i>Cebuella pygmaea niveiventris</i>", "Cebuella", "pygmaea");
        Assert.Equal("Cebuella pygmaea niveiventris", Assert.Single(names).Written);
    }

    [Theory]
    [InlineData("<i>et al.</i>")]
    [InlineData("<i>niveiventris</i>")]
    [InlineData("<i>Cebuella</i>")]
    [InlineData("Cebuella pygmaea, not in italics")]
    [InlineData("<i>X. y</i>")]
    [InlineData("")]
    public void Read_NoName_WhenNoSourceIsAsked(string notes) {
        Assert.Empty(TaxonomicNotesNames.Read(notes, "Cebuella", "pygmaea"));
    }

    [Fact]
    public void Read_AnAbbreviationTakesAnEarlierGenus_WhenNoSourceKnowsItWithTheLatest() {
        // "C. niveiventris" after Callithrix: a source knows Cebuella niveiventris, none Callithrix niveiventris.
        var names = TaxonomicNotesNames.Read("<i>Cebuella pygmaea</i>, <i>Callithrix jacchus</i> and <i>C. niveiventris</i>", "Cebuella", "pygmaea",
            isKnown: name => name == "Cebuella niveiventris");
        Assert.Equal("Cebuella niveiventris", names[^1].Full);
    }

    [Fact]
    public void Read_NamesOutsideItalics_WhenASourceHasThemNearTheTaxon_OrTheOwnGenusAbbreviated() {
        const string notes = "Data are few. Formerly Cebuella pygmaea niveiventris was a subspecies, with C. niveiventris and C. jacchus sometimes in Callithrix.";
        static bool Near(string name) => name is "Cebuella pygmaea niveiventris" or "Cebuella niveiventris" or "Data are";
        var names = TaxonomicNotesNames.Read(notes, "Cebuella", "pygmaea", Near, Near);
        // "Data are" has the form of a name and Near says yes, so it shows what the caller's answer decides.
        // "C. jacchus" is read as a Cebuella though no source has it: Cebuella is the latest genus with a C.
        Assert.Equal([("Data are", "Data are"), ("Cebuella pygmaea niveiventris", "Cebuella pygmaea niveiventris"), ("C. niveiventris", "Cebuella niveiventris"),
                ("C. jacchus", "Cebuella jacchus")],
            names.Select(n => (n.Written, n.Full)));
        Assert.All(names, n => Assert.False(n.Sure));
        // The third word is dropped when only the first two are a name.
        Assert.Equal("Cebuella niveiventris", Assert.Single(TaxonomicNotesNames.Read("Cebuella niveiventris is distinct.", "Cebuella", "pygmaea",
            n => n == "Cebuella niveiventris", n => n == "Cebuella niveiventris")).Full);
    }

    [Fact]
    public void Read_ALoneEpithetInItalics_OnlyWhenASourceHasItInTheTaxonsGenusOrSpecies() {
        static bool Known(string name) => name is "Balaenoptera brydei" or "Balaenoptera borealis schlegelii";
        var names = TaxonomicNotesNames.Read("The forms <i>brydei</i>, <i>schlegelii</i>, <i>borealis</i> and <i>omurai</i>; <i>sensu</i> Rice. Not italic: brydei.",
            "Balaenoptera", "borealis", Known, Known);
        Assert.Equal([("brydei", "Balaenoptera brydei"), ("schlegelii", "Balaenoptera borealis schlegelii")], names.Select(n => (n.Written, n.Full)));
    }

    // IUCN's markup of the Sei Whale's notes (assessment 130482064), with its empty paragraphs left out.
    private const string SeiWhaleNotes = "<p></p><p>The Sei Whale, <em>Balaenoptera borealis</em> is a recognized species but catch and sightings records of "
        + "Sei Whales prior to 1972 tended to include Bryde's Whales (<em>B. edeni </em><em>or</em><em> B. brydei</em>) in areas where both species occur. "
        + "The Society for Marine Mammalogy’s Committee on Taxonomy (Committee on Taxonomy 2017) recognizes two subspecies, <em>B. b. borealis</em> in the "
        + "Northern Hemisphere and <em>B. b. schlegelii</em> in the Southern Hemisphere, as proposed by Tomilin (1957). The Sei Whales found in the North "
        + "Pacific and North Atlantic have not been formally compared and so are still placed in the same nominate subspecies by default, although Huijser "
        + "<em>et al</em>. (2018) found a high degree of genetic divergence between North Atlantic and North Pacific Sei Whales.</span></p><p>  </p>";

    [Fact]
    public void Read_SeiWhale_WithNoSource() {
        var names = TaxonomicNotesNames.Read(SeiWhaleNotes, "Balaenoptera", "borealis");
        Assert.Equal([
            ("Balaenoptera borealis", "Balaenoptera borealis"),
            ("B. edeni", "Balaenoptera edeni"),
            ("B. brydei", "Balaenoptera brydei"),
            ("B. b. borealis", "Balaenoptera borealis borealis"),
            ("B. b. schlegelii", "Balaenoptera borealis schlegelii"),
        ], names.Select(n => (n.Written, n.Full)));
    }

    private static SiteTaxon Taxon(long id, string name, string kind = "species", string kingdom = "ANIMALIA", bool inRelease = true,
        string family = "BALAENOPTERIDAE", string? common = null, params string[] synonyms) {
        var words = name.Split(' ');
        var taxon = new SiteTaxon {
            TaxonId = id, ScientificName = name, Kind = kind, Kingdom = kingdom, Family = family, Genus = words[0], SpeciesEpithet = words[1],
            InRelease = inRelease, CommonNameEn = common, IucnSynonyms = synonyms.Select(s => new SiteSynonym(s)).ToList(),
        };
        if (common is not null) {
            taxon.IucnCommonNames = [new IucnCommonName(common, "en", true)];
        }
        return taxon;
    }

    private static ExtraEntry Extra(int id, string genus, string epithet, string family, string? colId = null, string? common = null) {
        var familyNode = new SiteTreeNode { Rank = "family", Name = family, Source = "iucn", ShowRank = true, Kingdom = "ANIMALIA" };
        return new ExtraEntry {
            ExtraId = id, Genus = genus, Epithet = epithet, Kingdom = "ANIMALIA", ColId = colId, Qid = colId is null ? id : null, CommonNameEn = common,
            Node = familyNode, FamilyNode = familyNode,
        };
    }

    private static SiteNotesNameIndex Index(IEnumerable<SiteTaxon> taxa, IEnumerable<ExtraEntry>? extras = null, params SiteInfraspecificName[] subspecies) {
        var list = taxa.ToList();
        var index = new SiteNotesNameIndex();
        index.AddTaxa(list);
        index.AddExtras(extras ?? []);
        index.AddSubspecies(subspecies, list.ToDictionary(t => t.TaxonId));
        return index;
    }

    private static List<(string Written, string Name, string Match, long? Taxon, int? Extra)> Found(SiteTaxon taxon, string notes, SiteNotesNameIndex index,
        SiteBuildStats? stats = null) =>
        SiteNotesNames.Find(taxon, 1, notes, index, stats ?? new SiteBuildStats())
            .Select(r => (r.NameInNotes, r.Name, r.Match, r.NamedTaxonId, r.ExtraId)).ToList();

    [Fact]
    public void Find_SeiWhale() {
        var sei = Taxon(2475, "Balaenoptera borealis", common: "Sei Whale");
        sei.EnglishNames.Add(("Northern Sei Whale", "mdd", false));
        // The Catalogue of Life also lists the subspecies' name as a synonym of the species.
        sei.ColSynonyms.Add(new SiteSynonym("Balaenoptera borealis schlegelii"));
        var edeni = Taxon(2476, "Balaenoptera edeni", common: "Bryde's Whale");
        var subpopulation = Taxon(117636167, "Balaenoptera edeni Gulf of Mexico subpopulation", kind: "subpopulation", common: "Bryde's Whale");
        var index = Index([sei, edeni, subpopulation],
            [Extra(7, "Balaenoptera", "brydei", "Balaenopteridae", common: "Bryde's Whale")],
            new SiteInfraspecificName(2475, "col", "7JDFN", "subspecies", "Balaenoptera borealis borealis", "Lesson, 1828"),
            new SiteInfraspecificName(2475, "mdd", "1006399", "subspecies", "Balaenoptera borealis schlegelii", "(Flower, 1865)"));
        Assert.Equal([
            ("B. edeni", "Balaenoptera edeni", "taxon", 2476L, null),
            // IUCN lists no synonym here, so it is Wikidata's species.
            ("B. brydei", "Balaenoptera brydei", "extra", null, 7),
            ("B. b. borealis", "Balaenoptera borealis borealis", "subspecies", 2475L, null),
            ("B. b. schlegelii", "Balaenoptera borealis schlegelii", "subspecies", 2475L, null),
            // The species, not its subpopulation or the extra species of the same common name. "Sei
            // Whale" and "Balaenoptera borealis" are the taxon's own names; no source has "North
            // Pacific Sei Whale".
            ("Bryde's Whales", "Bryde's Whale", "common", 2476L, (int?)null),
        ], Found(sei, SeiWhaleNotes, index));

        // With "Balaenoptera brydei" an IUCN synonym of Balaenoptera edeni, the name is that taxon.
        edeni.IucnSynonyms = [new SiteSynonym("Balaenoptera brydei")];
        var withSynonym = Found(sei, SeiWhaleNotes, Index([sei, edeni]));
        Assert.Contains(("B. brydei", "Balaenoptera brydei", "iucn-synonym", 2476L, (int?)null), withSynonym);
    }

    [Fact]
    public void Find_ACommonNameOfTheFamily_KnownOnlyWhenASourceHasIt() {
        var sei = Taxon(2475, "Balaenoptera borealis", common: "Sei Whale");
        var pacific = Taxon(9, "Balaenoptera pacifica", common: "North Pacific Sei Whale");
        var dolphin = Taxon(10, "Delphinus delphis", family: "DELPHINIDAE", common: "Common Dolphin");
        var rows = Found(sei, "North Atlantic and North Pacific Sei Whales differ. The common dolphin and the Sei Whale do too.", Index([sei, pacific, dolphin]));
        // "Common dolphin" is another family's; "Sei Whale" is the taxon's own.
        Assert.Equal([("North Pacific Sei Whales", "North Pacific Sei Whale", "common", 9L, (int?)null)], rows);
    }

    [Fact]
    public void Find_AOneWordCommonName_OnlyTheMainNameWrittenWithACapital() {
        var tiger = Taxon(1, "Panthera tigris", family: "FELIDAE", common: "Tiger");
        var lion = Taxon(2, "Panthera leo", family: "FELIDAE", common: "Lion");
        lion.IucnCommonNames.Add(new IucnCommonName("Simba", "en", false));
        lion.IucnCommonNames.Add(new IucnCommonName("African Lion", "en", false));
        var puma = Taxon(3, "Puma concolor", family: "FELIDAE", common: "Puma");
        var index = Index([tiger, lion, puma]);
        Assert.Equal("Lions", Assert.Single(Found(tiger, "Hybrids with Lions are known.", index)).Written);
        // Not in lower case, not a name that is not the main one, and not a word that is also a genus.
        Assert.Empty(Found(tiger, "Hybrids with lions, the Simba and the Puma are known.", index));
        // A plural of two words or more only with a capital: in lower case it is usually a group.
        Assert.Equal("African Lions", Assert.Single(Found(tiger, "African Lions and african lions.", index)).Written);
        // In lower case only a taxon's main English name.
        Assert.Empty(Found(tiger, "The african lion.", index));
        Assert.Equal("lion", Assert.Single(Found(puma, "The mountain lion and the tiger.", Index([tiger, puma, Taxon(4, "Felis leo", family: "FELIDAE", common: "Mountain Lion")]))).Written[^4..]);
    }

    [Fact]
    public void Find_ACommonNameThatIsAlsoAGroupsName_LeftOut() {
        var a = Taxon(1, "Saimiri sciureus", family: "CEBIDAE", common: "Squirrel Monkey");
        var b = Taxon(2, "Saimiri ustus", family: "CEBIDAE", common: "Golden-backed Squirrel Monkey");
        var index = Index([a, b]);
        Assert.Single(Found(b, "A Squirrel Monkey.", index));
        index.AddGroups([new SiteTreeNode { Rank = "genus", Name = "Saimiri", Source = "col", ShowRank = true, Kingdom = "ANIMALIA", CommonNameEn = "squirrel monkeys" }]);
        Assert.Empty(Found(b, "A Squirrel Monkey and other squirrel monkeys.", index));
    }

    [Fact]
    public void Find_AGenericCommonName_LeftOut_ALongerNameWithItIsRead() {
        var beetle = Taxon(1, "Canthon columbianus", family: "SCARABAEIDAE", common: "Dung Beetle");
        var other = Taxon(2, "Canthon aberrans", family: "SCARABAEIDAE", common: "Aberrant Canthon");
        var bean = Taxon(3, "Phaseolus vulgaris", family: "FABACEAE", common: "Bean");
        var runner = Taxon(4, "Phaseolus coccineus", family: "FABACEAE", common: "Runner Bean");
        var wild = Taxon(5, "Phaseolus acutifolius", family: "FABACEAE", common: "Tepary Bean");
        var index = Index([beetle, other, bean, runner, wild]);
        Assert.Empty(Found(other, "A Dung Beetle, like other Dung Beetles.", index));
        Assert.Equal([("Runner Bean", "Runner Bean", "common", (long?)4, (int?)null)], Found(wild, "A relative of the Bean and the Runner Bean.", index));
    }

    [Fact]
    public void Read_AnAbbreviatedSpecies_IsTheLatestSpeciesForATrinomial() {
        var names = TaxonomicNotesNames.Read("<i>O. alpina</i> and later <i>O. a. nitida</i>", "Ochotona", "hoffmanni");
        Assert.Equal("Ochotona alpina nitida", names[^1].Full);
    }

    [Fact]
    public void Find_ANameNoSourceHas_InItalicsInTheTaxonsGenusOrFamily_InPlainTextOnlyTheOwnGenusAbbreviated() {
        var sei = Taxon(2475, "Balaenoptera borealis");
        var humpback = Taxon(13006, "Megaptera novaeangliae");
        var index = Index([sei, humpback]);
        Assert.Equal([
            ("B. nova", "Balaenoptera nova", "none", null, null),
            ("Megaptera lalandii", "Megaptera lalandii", "none", null, (int?)null),
            ("B. plain", "Balaenoptera plain", "none", null, null),
        ], Found(sei, "<i>B. nova</i>, <i>Megaptera lalandii</i>, <i>Sensu stricto</i>, <i>Rorqualus boops</i>, <i>Balaenoptera sp.</i>, B. plain, B. sp., B. species, B. plain-group, B. holotype, M. plain and Megaptera plain.", index));
    }

    [Fact]
    public void Find_OwnNamesLeftOut_OwnSubspeciesAndRankMarkers() {
        var pygmaea = Taxon(136926, "Cebuella pygmaea", family: "CALLITRICHIDAE", synonyms: ["Callithrix pygmaea", "Cebuella pygmaea ssp. pygmaea"]);
        var niveiventris = Taxon(136865, "Cebuella niveiventris", family: "CALLITRICHIDAE", synonyms: ["Cebuella pygmaea ssp. niveiventris"]);
        var subspecies = Taxon(5, "Cebuella niveiventris ssp. alba", kind: "subspecies", family: "CALLITRICHIDAE");
        var index = Index([pygmaea, niveiventris, subspecies]);
        Assert.Equal([
            ("Cebuella pygmaea niveiventris", "Cebuella pygmaea ssp. niveiventris", "iucn-synonym", 136865L, null),
            ("C. niveiventris", "Cebuella niveiventris", "taxon", 136865L, (int?)null),
        ], Found(pygmaea, "<i>Cebuella pygmaea niveiventris</i>, <i>C. p. pygmaea</i>, <i>Callithrix pygmaea</i>, <i>Cebuella pygmaea</i> and <i>C. niveiventris</i>.", index));
        // A taxon's own subspecies is listed, with or without the rank marker.
        Assert.Equal(("Cebuella niveiventris alba", "Cebuella niveiventris ssp. alba", "taxon", 5L, (int?)null),
            Assert.Single(Found(niveiventris, "<i>Cebuella niveiventris alba</i>", index)));
    }

    [Fact]
    public void Find_EveryAssessment_AndTaxaNotInTheRelease() {
        // An old id whose 2008 and 2016 notes name the taxon it was split into.
        var old = Taxon(41758, "Platanista gangetica", inRelease: false, family: "PLATANISTIDAE");
        var minor = Taxon(41757, "Platanista minor", family: "PLATANISTIDAE", synonyms: ["Platanista gangetica ssp. minor"]);
        var notes = new Dictionary<long, List<(long, string)>> {
            [41758] = [(2016, "<i>P. minor</i>"), (2008, "<i>Platanista gangetica minor</i> or <i>Platanista minor</i>")],
            [41757] = [(2020, "<i>Platanista gangetica</i>")],
        };
        var stats = new SiteBuildStats();
        var rows = SiteNotesNames.Find([old, minor], notes, Index([old, minor]), stats);
        // Platanista gangetica is an old id, not in the release: named when no other source has the name.
        Assert.Equal([
            new SiteNotesNameRow(41757, 2020, 0, "Platanista gangetica", "Platanista gangetica", "scientific", "taxon", 41758, null),
            new SiteNotesNameRow(41758, 2008, 0, "Platanista gangetica minor", "Platanista gangetica ssp. minor", "scientific", "iucn-synonym", 41757, null),
            new SiteNotesNameRow(41758, 2008, 1, "Platanista minor", "Platanista minor", "scientific", "taxon", 41757, null),
            new SiteNotesNameRow(41758, 2016, 0, "P. minor", "Platanista minor", "scientific", "taxon", 41757, null),
        ], rows);
        Assert.Equal(2, stats.TaxaWithNotesNames);
        Assert.Equal(3, stats.NotesNamesByMatch["taxon"]);
    }

    [Fact]
    public void Find_OtherKingdomsAndNamesOfSeveralTaxa_LeftOut() {
        var bird = Taxon(1, "Ficus variegata", family: "FICIDAE");
        var plant = Taxon(2, "Ficus variegata", kingdom: "PLANTAE", family: "MORACEAE");
        var a = Taxon(4, "Ficus alpha", family: "FICIDAE", synonyms: ["Ficus beta"]);
        var b = Taxon(5, "Ficus gamma", family: "FICIDAE", synonyms: ["Ficus beta"]);
        var delta = Taxon(6, "Ficus delta", family: "FICIDAE");
        var index = Index([bird, plant, a, b, delta]);
        var stats = new SiteBuildStats();
        // Ficus variegata: only the animal of that name (the same kingdom as Ficus alpha). Ficus beta is its own synonym.
        Assert.Equal(1, Assert.Single(Found(a, "<i>Ficus variegata</i> and <i>Ficus beta</i>", index, stats)).Taxon);
        Assert.Empty(Found(delta, "<i>Ficus beta</i>", index, stats));
        Assert.Equal(1, stats.NotesNamesOfSeveralTaxa);
    }

    [Fact]
    public void Find_ACatalogueOfLifeSpeciesBeforeAnotherSourcesSynonym_AndThatBeforeAWikidataSpecies() {
        var edeni = Taxon(2476, "Balaenoptera edeni");
        edeni.ColSynonyms.Add(new SiteSynonym("Balaenoptera brydei"));
        edeni.ColSynonyms.Add(new SiteSynonym("Balaenoptera indica"));
        var sei = Taxon(2475, "Balaenoptera borealis");
        var index = Index([sei, edeni], [Extra(7, "Balaenoptera", "brydei", "Balaenopteridae", colId: "X1"), Extra(8, "Balaenoptera", "indica", "Balaenopteridae")]);
        Assert.Equal([
            ("Balaenoptera brydei", "Balaenoptera brydei", "extra", null, 7),
            ("B. indica", "Balaenoptera indica", "synonym", 2476L, (int?)null),
        ], Found(sei, "<i>Balaenoptera brydei</i> and <i>B. indica</i>", index));
    }
}

// The Red List Authority of a taxon record (taxon.ssc_groups): name and http(s) website only.
public class RedListAuthorityTests {
    [Fact]
    public void ReadSscGroups_NameAndWebsite_DescriptionLeftOut() {
        using var document = System.Text.Json.JsonDocument.Parse("""
            {"ssc_groups": [
              {"name": "IUCN SSC Primate Specialist Group", "url": "http://www.primate-sg.org/", "description": "Chair: A. B. (email: a@example.org)"},
              {"name": "IUCN SSC Primate Specialist Group", "url": "http://www.primate-sg.org/"},
              {"name": "Another group", "url": "mailto:a@example.org"},
              {"name": " ", "url": "https://example.org/"},
              {"url": "https://example.org/"}
            ]}
            """);
        Assert.Equal([("IUCN SSC Primate Specialist Group", "http://www.primate-sg.org/"), ("Another group", (string?)null)],
            SiteApiTaxaReader.ReadSscGroups(document.RootElement));
    }

    [Fact]
    public void ReadSscGroups_NoneWhenMissing() {
        using var document = System.Text.Json.JsonDocument.Parse("""{"scientific_name": "Ursus maritimus"}""");
        Assert.Empty(SiteApiTaxaReader.ReadSscGroups(document.RootElement));
    }
}
