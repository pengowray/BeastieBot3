using System;
using System.Collections.Generic;
using System.Linq;
using BeastieBot3.Shared.Wikitext;
using BeastieBot3.Site.Data;
using BeastieBot3.Site.Update;
using BeastieBot3.Wikipedia;

namespace BeastieBot3.Tests;

// What Beastie Bot's dry run (`wikipedia plan-taxobox-status`) does with one article.
public class TaxoboxStatusPlannerTests {
    private static readonly DateOnly Today = new(2026, 12, 17);

    private sealed class Lookup : IStatusLookup {
        public readonly Dictionary<long, StatusTaxon> Taxa = [];
        public readonly Dictionary<long, string> Scopes = [];
        public bool Dois { get; init; } = true;
        private readonly Dictionary<(string, StatusNameKind), List<long>> _names = [];

        public Lookup Taxon(long id, string name, string category, long assessment, int year, bool pe = false, string criteria = "3.1",
            params CitationAuthor[] authors) {
            var parts = new IucnCitationParts {
                TaxonId = id, AssessmentId = assessment, Year = year, ScientificName = name,
                Authors = authors.Length > 0 ? authors : [new(CitationAuthorKind.Person, "Smith, J.", "Smith", "J.")],
                DownloadedAtUtc = new DateTime(2026, 12, 11, 0, 0, 0, DateTimeKind.Utc), Doi = Dois ? $"10.2305/IUCN.UK.{year}-1.RLTS.T{id}A{assessment}.en" : null,
            };
            Taxa[id] = new StatusTaxon(id, name, true, null, new AssessmentRow(assessment, id, "Global", true, category, pe, false,
                null, criteria, year, null, null, parts.ToJson()));
            Scopes[assessment] = "Global";
            Name(name, StatusNameKind.Scientific, id);
            return this;
        }

        public Lookup Name(string name, StatusNameKind kind, long id) {
            if (!_names.TryGetValue((name, kind), out var ids)) {
                _names[(name, kind)] = ids = [];
            }
            ids.Add(id);
            return this;
        }

        public StatusTaxon? GetTaxon(long taxonId) => Taxa.GetValueOrDefault(taxonId);
        public IReadOnlyCollection<long> InReleaseTaxaWithName(string name, StatusNameKind kind) => _names.GetValueOrDefault((name, kind)) ?? [];
        public string? AssessmentScope(long assessmentId) => Scopes.GetValueOrDefault(assessmentId);
    }

    // Aus bus (taxon 5): VU in the old assessment 50 of 2016, EN in the latest one, 99 of 2026.
    private static Lookup AusBus(string category = "EN", bool pe = false) {
        var lookup = new Lookup().Taxon(5, "Aus bus", category, 99, 2026, pe);
        lookup.Scopes[50] = "Global";
        return lookup;
    }

    private const string OldCite = "{{cite iucn |author=Jones, K. |date=2016 |title=''Aus bus'' |volume=2016 |article-number=e.T5A50 |doi=10.2305/IUCN.UK.2016-1.RLTS.T5A50.en |access-date=1 May 2021}}";
    private const string NewCite = "{{cite iucn |author=Smith, J. |year=2026 |title=''Aus bus'' |volume=2026 |article-number=e.T5A99 |doi=10.2305/IUCN.UK.2026-1.RLTS.T5A99.en |access-date=11 December 2026}}";

    private static string Article(string status = "VU", string? statusRef = null, string text = "'''''Aus bus''''' is a beetle.", string system = "IUCN3.1") =>
        $"{{{{Short description|Beetle}}}}\n{{{{Speciesbox\n| name = Aus bus\n| status = {status}\n| status_system = {system}\n| status_ref = {statusRef ?? $"<ref name=\"iucn\">{OldCite}</ref>"}\n| genus = Aus\n| species = bus\n}}}}\n{text}\n";

    private static TaxoboxEditPlan Plan(string text, Lookup? lookup = null, long taxonId = 5) =>
        new TaxoboxStatusPlanner(lookup ?? AusBus(), Today, "2026-2").Plan("Aus bus", 1234, text, taxonId);

    private static void AssertSkipped(TaxoboxEditReason reason, TaxoboxEditPlan plan) {
        Assert.Equal((TaxoboxEditBucket.Skipped, reason), (plan.Bucket, Assert.Single(plan.Reasons)));
        Assert.Null(plan.After);
        Assert.Null(plan.NewText);
    }

    private static void AssertHeld(TaxoboxEditReason reason, TaxoboxEditPlan plan) {
        Assert.Equal((TaxoboxEditBucket.Held, reason), (plan.Bucket, Assert.Single(plan.Reasons)));
        Assert.NotNull(plan.After);
    }

    [Fact]
    public void TheStatusAndItsCitationAreReplacedAndNothingElse() {
        var plan = Plan(Article());
        Assert.Equal(TaxoboxEditBucket.Ready, plan.Bucket);
        Assert.Equal(Article("EN", $"<ref name=\"iucn\">{NewCite}</ref>"), plan.NewText);
        Assert.Equal("IUCN Red List 2026-2: status VU → EN (2026 assessment); citation updated ([[Wikipedia:Bots/Requests for approval/Beastie Bot|bot task]])", plan.EditSummary);
        Assert.Equal((true, true, 50L), (plan.CategoryChanged, plan.CitationChanged, plan.CitedAssessment));
    }

    [Fact]
    public void OtherIucnTemplatesInTheArticleAreLeftAlone() {
        const string text = "* ''Aus bus'' {{IUCN status|VU|5/50|1|year=2016}}\n{|\n! Species !! IUCN status\n|-\n| ''Aus bus'' || VU\n|}";
        var plan = Plan(Article(text: text));
        Assert.Equal(TaxoboxEditBucket.Ready, plan.Bucket);
        Assert.EndsWith(text + "\n", plan.NewText);
    }

    [Fact]
    public void WithTheSameCategoryOnlyTheCitationChanges() {
        var plan = Plan(Article(), AusBus("VU"));
        Assert.Equal((TaxoboxEditBucket.Ready, false, true), (plan.Bucket, plan.CategoryChanged, plan.CitationChanged));
        Assert.Contains("citation updated to the 2026 assessment; status is still VU", plan.EditSummary);
    }

    [Fact]
    public void WithTheLatestCitationOnlyTheStatusChanges() {
        var plan = Plan(Article(statusRef: $"<ref>{NewCite}</ref>"));
        Assert.Equal(Article("EN", $"<ref>{NewCite}</ref>"), plan.NewText);
        Assert.Contains("status VU → EN (2026 assessment) (", plan.EditSummary);
    }

    [Fact]
    public void AnArticleWithTheLatestStatusAndCitationIsUpToDate() =>
        Assert.Equal(TaxoboxEditBucket.UpToDate, Plan(Article("EN", $"<ref>{NewCite}</ref>")).Bucket);

    [Fact]
    public void NtUnderCriteria23IsShownAsLowerRiskSoItIsNotAChange() {
        var lookup = new Lookup().Taxon(5, "Aus bus", "LR/nt", 99, 1996, criteria: "2.3");
        Assert.Equal(TaxoboxEditBucket.UpToDate, Plan(Article("NT", $"<ref>{NewCite}</ref>", system: "IUCN2.3"), lookup).Bucket);
        var changed = Plan(Article("NT", $"<ref>{NewCite}</ref>"), lookup);
        Assert.Equal(("NT", "LR/nt", "IUCN2.3"), (changed.StatusBefore, changed.StatusAfter, changed.SystemAfter));
    }

    [Theory]
    [InlineData("{{Taxobox | genus = Aus }}")]
    [InlineData("{{Speciesbox | status = G1 | status_system = TNC | genus = Aus | species = bus }}")]
    public void AnArticleWithNoIucnStatusIsNotUpdated(string text) => Assert.Equal(TaxoboxEditBucket.NoIucnStatus, Plan(text).Bucket);

    // ---------------------------------------------------------------- skipped

    [Theory]
    [InlineData("{{nobots}}", true)]
    [InlineData("{{Bots|deny=all}}", true)]
    [InlineData("{{bots|deny=OtherBot, Beastie Bot}}", true)]
    [InlineData("{{bots|deny=BeastieBot}}", true)]
    [InlineData("{{bots|allow=none}}", true)]
    [InlineData("{{bots|allow=OtherBot}}", true)]
    [InlineData("{{bots}}", false)]
    [InlineData("{{bots|deny=OtherBot}}", false)]
    [InlineData("{{bots|allow=OtherBot,Beastie_Bot}}", false)]
    [InlineData("{{bots|allow=all}}", false)]
    [InlineData("<!-- {{nobots}} -->", false)]
    [InlineData("<nowiki>{{nobots}}</nowiki>", false)]
    public void PagesThatOptOutOfBotEditsAreSkipped(string template, bool excluded) {
        var plan = Plan(template + "\n" + Article());
        if (excluded) {
            AssertSkipped(TaxoboxEditReason.BotsExcluded, plan);
        } else {
            Assert.Equal(TaxoboxEditBucket.Ready, plan.Bucket);
        }
    }

    [Theory]
    [InlineData("", nameof(TaxoboxEditReason.NoReference))]
    [InlineData("<ref name=\"iucn\"/>", nameof(TaxoboxEditReason.ReferenceElsewhere))]
    [InlineData("<ref name=\"iucn\"/><ref name=\"other\"/>", nameof(TaxoboxEditReason.ReferenceElsewhere))]
    [InlineData("<ref>{{cite journal |title=Aus bus |journal=Beetles |page=12}}</ref>", nameof(TaxoboxEditReason.OtherCitation))]
    [InlineData("<ref>{{cite web |title=Aus bus |url=https://eunis.eea.europa.eu/species/319485}}</ref>", nameof(TaxoboxEditReason.OtherCitation))]
    [InlineData("{{sfn|Smith|2016}}", nameof(TaxoboxEditReason.OtherCitation))]
    [InlineData("<ref>{{cite web |title=Aus bus |url=http://www.iucnredlist.org/details/5/0}}</ref>", nameof(TaxoboxEditReason.CitesNoAssessment))]
    [InlineData("<ref>{{cite journal |title=Cus dus |page=e.T7A70}}</ref>", nameof(TaxoboxEditReason.CitesOtherTaxon))]
    [InlineData("<ref>{{cite journal |title=Aus bus |page=e.T5A50 |url=https://www.iucnredlist.org/species/7/70}}</ref>", nameof(TaxoboxEditReason.CitesOtherTaxon))]
    [InlineData("<ref>{{cite journal |title=Aus bus |page=e.T5A52}}</ref>", nameof(TaxoboxEditReason.CitesRegionalAssessment))]
    [InlineData("<ref>{{cite journal |title=Aus bus |page=e.T5A50}} Listed as Vulnerable (VU A1c v2.3)</ref>", nameof(TaxoboxEditReason.MoreThanOneCitation))]
    [InlineData("<ref>Jones, K. 2016. Aus bus. IUCN: e.T5A50. Database entry includes a range map.</ref>", nameof(TaxoboxEditReason.MoreThanOneCitation))]
    [InlineData("<ref>Jones, K. 2016. Aus bus. IUCN: e.T5A50. {{cite book |title=Beetles}}</ref>", nameof(TaxoboxEditReason.MoreThanOneCitation))]
    [InlineData("<ref>{{cite iucn |title=Aus bus |date=2016}}</ref>", nameof(TaxoboxEditReason.CitesNoAssessment))]
    [InlineData("<ref>" + OldCite + "</ref><ref>{{cite web |title=Other}}</ref>", nameof(TaxoboxEditReason.MoreThanOneCitation))]
    [InlineData("<ref>{{cite iucn |title=''Cus dus'' |date=2016 |article-number=e.T7A70}}</ref>", nameof(TaxoboxEditReason.CitesOtherTaxon))]
    [InlineData("<ref>{{cite iucn |title=''Aus bus'' |date=2016 |article-number=e.T5A51}}</ref>", nameof(TaxoboxEditReason.CitesUnknownAssessment))]
    [InlineData("<ref>{{cite iucn |title=''Aus bus'' |date=2016 |article-number=e.T5A52}}</ref>", nameof(TaxoboxEditReason.CitesRegionalAssessment))]
    [InlineData("<ref>{{cite iucn |title=''Aus bus'' |date=2027 |article-number=e.T5A50}}</ref>", nameof(TaxoboxEditReason.CitesNewerAssessment))]
    public void AnUnclearReferenceIsSkipped(string statusRef, string reason) {
        var lookup = AusBus().Taxon(7, "Cus dus", "LC", 70, 2016);
        lookup.Scopes[52] = "Europe";
        AssertSkipped(Enum.Parse<TaxoboxEditReason>(reason), Plan(Article(statusRef: statusRef), lookup));
    }

    [Fact]
    public void TheWordGlobalAfterTheReferenceIsKept() =>
        Assert.EndsWith("</ref> (Global)", Plan(Article(statusRef: $"<ref>{OldCite}</ref> (Global)")).After);

    // IUCN gave the common frog a new taxon id: the old id, under the same name, is still the frog.
    [Theory]
    [InlineData("Aus bus", true)]
    [InlineData("Aus latus", false)]
    public void AnEarlierTaxonIdCountsOnlyUnderTheSameName(string oldName, bool same) {
        var lookup = AusBus();
        lookup.Taxa[3] = new StatusTaxon(3, oldName, false, 5, null);
        lookup.Scopes[30] = "Global";
        var plan = Plan(Article(statusRef: "<ref>{{cite iucn |title=''Aus bus'' |date=2012 |article-number=e.T3A30}}</ref>"), lookup);
        if (same) {
            Assert.Equal(TaxoboxEditBucket.Ready, plan.Bucket);
        } else {
            AssertSkipped(TaxoboxEditReason.CitesOtherTaxon, plan);
        }
    }

    [Fact]
    public void ATaxoboxThatLeadsToAnotherTaxonIsSkipped() {
        var lookup = new Lookup().Taxon(5, "Aus novus", "EN", 99, 2026).Name("Aus bus", StatusNameKind.Synonym, 5);
        lookup.Scopes[50] = "Global";
        AssertSkipped(TaxoboxEditReason.TaxonNotMatched, Plan(Article(), lookup));
    }

    [Fact]
    public void TwoTaxoboxesOrTwoDefinitionsOfTheReferenceAreSkipped() {
        AssertSkipped(TaxoboxEditReason.SeveralTaxoboxes, Plan(Article() + "{{Speciesbox | genus = Cus | species = dus }}"));
        AssertSkipped(TaxoboxEditReason.ReferenceDefinedTwice, Plan(Article(text: $"Text.<ref name=iucn>{OldCite}</ref>")));
        AssertSkipped(TaxoboxEditReason.InUse, Plan("{{in use}}\n" + Article()));
        AssertSkipped(TaxoboxEditReason.StatusNotRead, Plan(Article().Replace("| genus", "| status = LC\n| genus")));
    }

    // ---------------------------------------------------------------- held

    [Fact]
    public void ACategoryChangeIsHeldWhenTheTextUsesTheReference() {
        const string text = "It eats leaves. The [[IUCN Red List|Red List]] gives it as ''vulnerable''.<ref name=iucn /> It is blue.";
        var plan = Plan(Article(text: text));
        AssertHeld(TaxoboxEditReason.ReferenceUsedInText, plan);
        Assert.Equal(["The Red List gives it as vulnerable."], plan.Sentences);
        Assert.Equal("The Red List gives it as vulnerable.", plan.OldCategoryInText);
        AssertHeld(TaxoboxEditReason.ReferenceUsedInText, Plan(Article(text: "Text.{{r|iucn}}")));

        // With the same category, the text still agrees with the new assessment's category.
        var same = Plan(Article(text: text), AusBus("VU"));
        Assert.Equal((TaxoboxEditBucket.Ready, 1), (same.Bucket, same.ReferenceUses));
    }

    [Fact]
    public void PossiblyExtinctIsShownButAPersonDecidesWhenItEnds() {
        var pe = Plan(Article("CR"), AusBus("CR", pe: true));
        Assert.Equal((TaxoboxEditBucket.Ready, "PE"), (pe.Bucket, pe.StatusAfter));
        AssertHeld(TaxoboxEditReason.PossiblyExtinct, Plan(Article("PE"), AusBus("CR")));
        AssertHeld(TaxoboxEditReason.Extinct, Plan(Article("CR"), AusBus("EX")));
        AssertHeld(TaxoboxEditReason.Extinct, Plan(Article("EX")));
    }

    [Fact]
    public void AnEditorsCommentBesideTheStatusIsHeld() {
        var plan = Plan(Article("VU<!-- the 2026 assessment is for the species before it was split -->"));
        AssertHeld(TaxoboxEditReason.EditorComment, plan);
        Assert.Equal("the 2026 assessment is for the species before it was split", plan.Comment);
    }

    [Fact]
    public void ALatestCitationElsewhereAndAWrongSystemAreHeld() {
        AssertHeld(TaxoboxEditReason.LatestCitedElsewhere, Plan(Article(text: $"Text.<ref>{NewCite}</ref>")));
        AssertHeld(TaxoboxEditReason.OnlyStatusSystem, Plan(Article("EN", $"<ref>{NewCite}</ref>", system: "IUCN2.3")));
    }

    [Theory]
    [InlineData("| genus = Aus\n| species = bus<ref name=msw3>{{MSW3 Groves |pages=177 |heading=Species ''Aus bus''}}</ref>")]
    [InlineData("| taxon = Aus bus<ref name=\"msw3\" />")]
    public void AReferenceAfterTheNameIsNotPartOfTheName(string nameLines) =>
        Assert.Equal(TaxoboxEditBucket.Ready, Plan(Article().Replace("| genus = Aus\n| species = bus", nameLines)).Bucket);

    [Fact]
    public void LcUnderCriteria23ToLcIsHeldWhenOnlyTheSystemChanges() =>
        AssertHeld(TaxoboxEditReason.OnlyStatusSystem, Plan(Article("LC", $"<ref>{NewCite}</ref>", system: "IUCN2.3"), AusBus("LC")));

    [Fact]
    public void ACitationWithoutADoiIsHeld() {
        var lookup = new Lookup { Dois = false }.Taxon(5, "Aus bus", "EN", 99, 2026);
        lookup.Scopes[50] = "Global";
        AssertHeld(TaxoboxEditReason.CitationWithoutDoi, Plan(Article(), lookup));
    }

    // ---------------------------------------------------------------- other ways to cite

    [Theory]
    [InlineData("<ref name=x>{{Cite journal | author = Jones, K. | title = ''Aus bus'' | journal = [[The IUCN Red List of Threatened Species]] | page = e.T5A50 | date = 2016 }}</ref>", "<ref name=x>", "</ref>", true)]
    [InlineData("<ref>{{cite web |author=Jones, K. |title=Aus bus |url=https://www.iucnredlist.org/species/5/50}}.</ref>", "<ref>", ".</ref>", true)]
    [InlineData("<ref name=iucn>Jones, K. 2016. ''Aus bus''. [[The IUCN Red List of Threatened Species]] 2016: e.T5A50. {{doi|10.2305/IUCN.UK.2016-1.RLTS.T5A50.en}}</ref>", "<ref name=iucn>", "</ref>", false)]
    public void AnotherCitationTemplateOrPlainTextBecomesCiteIucn(string old, string opening, string closing, bool template) {
        var plan = Plan(Article(statusRef: old));
        var cite = template ? NewCite : NewCite.Replace("|author=Smith, J.", "|last1=Smith |first1=J.");
        Assert.Equal(TaxoboxEditBucket.Ready, plan.Bucket);
        Assert.Equal(template ? "OtherTemplate" : "PlainText", plan.Form.ToString());
        Assert.Equal(Article("EN", opening + cite + closing), plan.NewText);
        Assert.Contains(old, plan.Before);
        Assert.Contains(cite, plan.After);
    }

    [Fact]
    public void AnotherCitationOfTheLatestAssessmentIsKept() {
        const string latest = "<ref>{{cite journal |title=Aus bus |page=e.T5A99}}</ref>";
        Assert.Equal(Article("EN", latest), Plan(Article(statusRef: latest)).NewText);
        Assert.Equal(TaxoboxEditBucket.UpToDate, Plan(Article("EN", latest)).Bucket);
    }

    [Fact]
    public void ACitationThatHoldsMoreThanTheNewOneCanIsHeld() {
        AssertHeld(TaxoboxEditReason.LinkedAuthors, Plan(Article(statusRef: "<ref>[[species:Karl Jones|Jones K]] (2016). ''Aus bus''. The [[IUCN]] Red List of Threatened Species 2016: e.T5A50.</ref>")));
        AssertHeld(TaxoboxEditReason.CitationExtras, Plan(Article(statusRef: "<ref>{{cite book |title=IUCN Red List |pages=e.T5A50 |ref=iucn}}</ref>")));
        AssertHeld(TaxoboxEditReason.CitationExtras, Plan(Article(statusRef: $"<ref>{OldCite.Replace("|date", "|quote=It is blue. |date")}</ref>")));
    }

    [Fact]
    public void AReferenceInTheListOfReferencesIsReplacedThere() {
        string Text(string cite) => $"It is blue.\n== References ==\n{{{{reflist|refs=\n<ref name=\"iucn\">{cite}</ref>\n}}}}";
        var plan = Plan(Article(statusRef: "<ref name=iucn />", text: Text(OldCite)));
        Assert.Equal((TaxoboxEditBucket.Ready, StatusCitationForm.DefinedElsewhere), (plan.Bucket, plan.Form));
        Assert.Equal(Article("EN", "<ref name=iucn />", Text(NewCite)), plan.NewText);
        Assert.EndsWith($"…\n<ref name=\"iucn\">{NewCite}</ref>", plan.After);
    }

    // The definition stands after a sentence, which the new assessment may not support.
    [Fact]
    public void AReferenceDefinedInTheTextIsHeldWhenTheCategoryChanges() {
        var text = $"The species is vulnerable.<ref name=\"iucn\">{OldCite}</ref> It is blue.";
        var plan = Plan(Article(statusRef: "<ref name=iucn />", text: text));
        AssertHeld(TaxoboxEditReason.ReferenceUsedInText, plan);
        Assert.Equal(["The species is vulnerable."], plan.Sentences);

        var same = Plan(Article(statusRef: "<ref name=iucn />", text: text), AusBus("VU"));
        Assert.Equal((TaxoboxEditBucket.Ready, 1), (same.Bucket, same.ReferenceUses));
        Assert.Contains($"vulnerable.<ref name=\"iucn\">{NewCite}</ref> It is blue.", same.NewText);
    }

    // ---------------------------------------------------------------- the citation's style

    [Fact]
    public void TheNewCitationKeepsTheOldOnesAuthorStyleAndLinks() {
        var lookup = new Lookup().Taxon(5, "Aus bus", "EN", 99, 2026, authors: [
            new(CitationAuthorKind.Person, "Bates, M.F.", "Bates", "M.F."), new(CitationAuthorKind.Person, "Smith, J.", "Smith", "J.")]);
        lookup.Scopes[50] = "Global";
        string Cite(string old) => Plan(Article(statusRef: $"<ref>{{{{cite iucn {old} |date=2016 |article-number=e.T5A50}}}}</ref>"), lookup).After!;

        Assert.Contains("{{cite iucn |author=Bates, M.F. |author2=Smith, J. |year=2026", Cite("|author=Jones, K."));
        Assert.Contains("{{cite iucn |last1=Bates |first1=M.F. |author-link1=Michael Bates |last2=Smith |first2=J. |name-list-style=amp |year=2026",
            Cite("|last1=Jones |first1=K. |last2=Bates |first2=M. F. |author-link2=Michael Bates |name-list-style=amp"));
        Assert.Contains("|author2=Smith, J. |display-authors=1 |year=2026", Cite("|author=Jones, K. |author2=Lee, P. |display-authors=1"));
        Assert.DoesNotContain("display-authors", Cite("|author=Jones, K. |author2=Lee, P. |display-authors=2"));
        Assert.Contains("|author=Bates, M.F. |author-link=species:Michael F. Bates |author2=Smith, J. |year", Cite("|author=Bates, M.F. |author-link=species:Michael F. Bates"));
    }

    [Theory]
    [InlineData("ab[cd]ef", "ab[XYZ]ef", true)]
    [InlineData("ab[cd]ef", "ab[]ef", true)]
    [InlineData("ab[cd]ef", "aX[cd]ef", false)]
    [InlineData("ab[cd]ef", "ab[cd]eX", false)]
    [InlineData("ab[cd]ef", "ab", false)]
    public void ChangesOutsideTheTaxoboxAreFound(string before, string after, bool inside) =>
        Assert.Equal(inside, TaxoboxStatusPlanner.ChangesOnlyInside(before, after, new TextSpan(2, 6)));

    [Fact]
    public void TheReportCountsEachResultAndShowsSamples() {
        TaxoboxEditPlan[] plans = [Plan(Article()), Plan(Article(), AusBus("VU")), Plan(Article(statusRef: "")), Plan(Article("EN", $"<ref>{NewCite}</ref>"))];
        var report = new TaxoboxStatusReport(plans, "2026-2", "2026-12-17", notDownloaded: 0);
        var summary = report.Summary();
        Assert.Contains("| Edit is ready | 2 | edits.csv |", summary);
        Assert.Contains("| status_ref is empty or missing | 1 |", summary);
        Assert.Contains("| VU | EN | 1 |", summary);
        var samples = report.Samples();
        Assert.Contains("==== Category and citation ====", samples);
        Assert.Contains("[[Special:PermanentLink/1234|revision 1234]]", samples);
        Assert.Equal(2, samples.Split("Edit summary: <nowiki>").Length - 1);
    }
}
