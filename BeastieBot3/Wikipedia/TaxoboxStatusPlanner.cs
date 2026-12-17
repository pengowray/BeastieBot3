using System.Globalization;
using System.Text.RegularExpressions;
using BeastieBot3.Shared.Wikitext;
using BeastieBot3.Site.Data;
using BeastieBot3.Site.Update;

// Decides what Beastie Bot does with one species article whose taxobox has an IUCN status: edit it,
// hold the edit for a person to decide, or skip it. The edit itself is the public site's
// (StatusUpdater, the code behind /update) limited to the taxobox; this class only decides whether
// the edit is safe to make without a person looking at it.
//
// An edit is ready only when the article has one taxobox, the taxobox names the taxon, and its
// status_ref is one reference to a global assessment of that taxon. Everything else is skipped with
// a reason. See TaxoboxEditReason for the edits that are held.
//
// The reference is usually <ref>{{cite iucn}}</ref> in status_ref, and StatusUpdater replaces it. For
// the other forms (StatusCitationForm) this class puts the new {{cite iucn}} in the place of the old
// citation first, and StatusUpdater then changes only the status lines.

namespace BeastieBot3.Wikipedia;

internal enum TaxoboxEditBucket {
    /// The taxobox has the latest category, status_system and citation.
    UpToDate,
    /// The taxobox has no IUCN status, so there is nothing to update.
    NoIucnStatus,
    /// The edit can be made.
    Ready,
    /// The edit is worked out, but a person has to decide (Reasons).
    Held,
    /// No edit (Reasons has one reason).
    Skipped,
}

/// How the article writes the citation of its taxobox status.
internal enum StatusCitationForm {
    /// <ref>{{cite iucn}}</ref> in status_ref.
    CiteIucn,
    /// <ref>{{cite journal}}</ref> in status_ref, or another citation template.
    OtherTemplate,
    /// <ref>Smith, J. 2016. ''Aus bus''. The IUCN Red List of Threatened Species ...</ref> in status_ref.
    PlainText,
    /// status_ref is <ref name="X"/>, and <ref name="X">...</ref> is somewhere else in the article.
    DefinedElsewhere,
}

internal enum TaxoboxEditReason {
    // ---- skipped
    /// {{nobots}} or {{bots}} keeps this bot out (BotExclusion).
    BotsExcluded,
    /// {{in use}} or {{under construction}}.
    InUse,
    /// Two or more taxoboxes.
    SeveralTaxoboxes,
    /// The status parameter appears twice, or has something that is not an IUCN category.
    StatusNotRead,
    /// The taxobox's name leads to another taxon than the article's, or only through a synonym.
    TaxonNotMatched,
    /// No status_ref.
    NoReference,
    /// status_ref is only <ref name="X"/>, and the article has no definition of X, or status_ref names several references.
    ReferenceElsewhere,
    /// The reference has no link, DOI or electronic page number (e.T1A2) of the IUCN Red List, or is not a <ref>.
    OtherCitation,
    /// status_ref has a {{cite iucn}} and something else, such as a second reference or a note.
    MoreThanOneCitation,
    /// The {{cite iucn}} has no assessment id.
    CitesNoAssessment,
    /// The {{cite iucn}} is of another taxon.
    CitesOtherTaxon,
    /// The site database does not have the cited assessment.
    CitesUnknownAssessment,
    /// The {{cite iucn}} is of a regional assessment.
    CitesRegionalAssessment,
    /// The {{cite iucn}} has a later year than the latest assessment.
    CitesNewerAssessment,
    /// The article defines the reference's name twice; changing one definition would show a cite error.
    ReferenceDefinedTwice,
    /// The site has no citation for the latest assessment.
    NoCitation,
    /// The article would not be up to date after the edit, or the edit reaches outside the taxobox.
    NotStable,

    // ---- held
    /// The plain-text citation links its authors ([[species:Varol Tok|Tok V]]); {{cite iucn}} would lose the links.
    LinkedAuthors,
    /// The old citation has |ref= or |quote=, which the new one would lose.
    CitationExtras,
    /// IUCN has no DOI for the latest assessment; the bot request says each new citation has one.
    CitationWithoutDoi,
    /// An editor left a comment in one of the status parameters, such as "the 2024 assessment is for
    /// the species before it was split" (TaxoboxEditPlan.Comment).
    EditorComment,
    /// The status is PE or PEW (possibly extinct) and stops being one of them.
    PossiblyExtinct,
    /// The status changes to or from EX or EW: the taxobox's extinct= and the text need changes too.
    Extinct,
    /// The category changes, and the article's text uses the same reference.
    ReferenceUsedInText,
    /// The article already cites the latest assessment somewhere else.
    LatestCitedElsewhere,
    /// Only status_system is wrong (IUCN3.1 for an assessment made under criteria 2.3, or the reverse).
    OnlyStatusSystem,
}

/// One article's result. StatusBefore and StatusAfter are the codes a reader sees (DisplayedCode).
/// Before and After are the taxobox's status, status_system and status_ref lines. CitedAssessment: the assessment id status_ref cites. Sentences: the ends of the sentences
/// that use the reference, for ReferenceUsedInText. OldCategoryInText: the first sentence outside
/// the taxobox that names the old category, when the category changes.
internal sealed record TaxoboxEditPlan(string Title, long? RevisionId, TaxoboxEditBucket Bucket, IReadOnlyList<TaxoboxEditReason> Reasons) {
    public StatusTaxon? Taxon { get; init; }
    public string? StatusBefore { get; init; }
    public string? SystemBefore { get; init; }
    public string? StatusAfter { get; init; }
    public string? SystemAfter { get; init; }
    public long? CitedAssessment { get; init; }
    public bool CategoryChanged { get; init; }
    public bool CitationChanged { get; init; }
    public StatusCitationForm Form { get; init; }
    public int ReferenceUses { get; init; }
    public IReadOnlyList<string> Sentences { get; init; } = [];
    public string? OldCategoryInText { get; init; }
    /// The comments in the status parameters.
    public string? Comment { get; init; }
    public string? Before { get; init; }
    public string? After { get; init; }
    public string? NewText { get; init; }
    public string? EditSummary { get; init; }
}

internal sealed partial class TaxoboxStatusPlanner {
    private const int MaxSentence = 240;

    private readonly IStatusLookup _lookup;
    private readonly string? _release;
    private readonly StatusUpdater _updater;

    public TaxoboxStatusPlanner(IStatusLookup lookup, DateOnly today, string? release) {
        _lookup = lookup;
        _release = release;
        _updater = new StatusUpdater(lookup, today, options: new StatusUpdateOptions { TaxoboxesOnly = true, KeepCitationStyle = true });
    }

    /// taxonId: the taxon whose article this is (taxon.enwiki_title in the site database).
    public TaxoboxEditPlan Plan(string title, long? revisionId, string text, long taxonId) {
        var s = new WikitextScanner(text);
        TaxoboxEditPlan Result(TaxoboxEditBucket bucket, params TaxoboxEditReason[] reasons) => new(title, revisionId, bucket, reasons);

        var boxes = s.Templates.Where(StatusUpdater.IsTaxobox).ToList();
        var withStatus = boxes.Where(b => Value(s, b, "status").Length > 0 && IsIucnSystem(Value(s, b, "status_system"))).ToList();
        if (withStatus.Count == 0) {
            return Result(TaxoboxEditBucket.NoIucnStatus);
        }
        var box = withStatus[0];
        var (statusBefore, systemBefore) = (Value(s, box, "status"), Value(s, box, "status_system"));
        var taxon = _lookup.GetTaxon(taxonId);
        if (taxon?.LatestGlobal is not { } latest) {
            return Result(TaxoboxEditBucket.Skipped, TaxoboxEditReason.TaxonNotMatched) with { StatusBefore = statusBefore, SystemBefore = systemBefore };
        }
        var statusAfter = SpeciesboxStatus.ToStatusCode(latest.Category, latest.PossiblyExtinct, latest.PossiblyExtinctInTheWild);
        var systemAfter = SpeciesboxStatus.ToStatusSystem(statusAfter, latest.CriteriaVersion);
        var statusRef = box.Named("status_ref");
        var refText = statusRef is null ? string.Empty : s.CoreText(statusRef.Value);
        var (reference, referenceProblem) = statusRef is null ? (null, null) : FindReference(s, statusRef);
        var cite = reference is null ? statusRef is null ? null : s.TemplatesWithin(statusRef.Value).FirstOrDefault(t => t.Name == "cite iucn")
            : reference.Template is { Name: "cite iucn" } template ? template : null;
        var cited = SiteBuild.SiteTaxoboxStatusReader.RefAssessmentId(refText, s.Masked);
        var parts = Site.Pages.IucnReference.ReadParts(latest.CitationJson);
        // A citation that is not {{cite iucn}} can give an erratum's id beside the id in the DOI.
        var citesLatest = cite is not null ? StatusUpdater.CitesLatest(s, cite, latest, parts)
            : cited == latest.AssessmentId || (reference is not null && CitedIds(s, reference).Contains(latest.AssessmentId));

        var (codeBefore, codeAfter) = (DisplayedCode(statusBefore, systemBefore), DisplayedCode(statusAfter, systemAfter));
        var categoryChanged = codeBefore != codeAfter;
        var systemChanged = !categoryChanged && !string.Equals(Compact(systemBefore), systemAfter, StringComparison.OrdinalIgnoreCase);
        var basis = Result(TaxoboxEditBucket.UpToDate) with {
            Taxon = taxon, StatusBefore = codeBefore, SystemBefore = systemBefore, StatusAfter = codeAfter, SystemAfter = systemAfter,
            CitedAssessment = cited, CategoryChanged = categoryChanged, Form = reference?.Form ?? StatusCitationForm.CiteIucn,
        };
        // A reference with no assessment id is not a reason to edit by itself.
        if (!categoryChanged && !systemChanged && (cited is null || citesLatest)) {
            return basis;
        }
        TaxoboxEditPlan Skip(TaxoboxEditReason reason) => basis with { Bucket = TaxoboxEditBucket.Skipped, Reasons = [reason] };

        if (BotExclusion.IsExcluded(s)) {
            return Skip(TaxoboxEditReason.BotsExcluded);
        }
        if (s.Templates.Any(t => t.Name is "in use" or "inuse" or "in creation" or "under construction" or "underconstruction" or "goceinuse")) {
            return Skip(TaxoboxEditReason.InUse);
        }
        if (boxes.Count > 1) {
            return Skip(TaxoboxEditReason.SeveralTaxoboxes);
        }
        if (new[] { "status", "status_system", "status_ref" }.Any(name => box.Parameters.Count(p => p.Name is not null && WikitextScanner.NormalizeParameterName(p.Name) == name) > 1)) {
            return Skip(TaxoboxEditReason.StatusNotRead);
        }

        if (refText.Length == 0) {
            return Skip(TaxoboxEditReason.NoReference);
        }
        if (reference is null) {
            return Skip(referenceProblem ?? TaxoboxEditReason.OtherCitation);
        }
        if (cited is null) {
            return Skip(TaxoboxEditReason.CitesNoAssessment);
        }
        if (!citesLatest && (cite is not null ? CitationProblem(s, cite, taxon, latest) : CitationProblem(s, reference, taxon)) is { } problem) {
            return Skip(problem);
        }
        var name = reference.Name;
        if (name is not null && References(s).Count(r => r.Name == name && r.IsDefinition) > 1) {
            return Skip(TaxoboxEditReason.ReferenceDefinedTwice);
        }

        // StatusUpdater replaces a {{cite iucn}} in status_ref. Other citations are replaced here.
        var (edited, editedBox) = (text, box);
        if (!citesLatest && reference.Form != StatusCitationForm.CiteIucn) {
            if (parts is null) {
                return Skip(TaxoboxEditReason.NoCitation);
            }
            var old = reference.Citation;
            edited = text[..old.Start] + _updater.ReplacementCitation(latest, parts, s, reference.Template) + text[old.End..];
            if (new WikitextScanner(edited).Templates.Where(StatusUpdater.IsTaxobox).ToList() is not [var only]) {
                return Skip(TaxoboxEditReason.NotStable);
            }
            editedBox = only;
        }
        var result = _updater.Update(edited);
        var finding = result.Findings.SingleOrDefault(f => f.Kind == StatusItemKind.Taxobox);
        if (finding is null || finding.Notes.Any(n => n.Kind is StatusNoteKind.OtherStatusSystem or StatusNoteKind.UnknownStatusCode or StatusNoteKind.NoCode)) {
            return Skip(TaxoboxEditReason.StatusNotRead);
        }
        if (finding.Taxon?.TaxonId != taxonId || finding.Notes.Any(n => n.Kind is StatusNoteKind.MatchedBySynonym or StatusNoteKind.MatchedByCitation)) {
            return Skip(TaxoboxEditReason.TaxonNotMatched);
        }
        if (finding.Notes.Any(n => n.Kind == StatusNoteKind.NoCitation)) {
            return Skip(TaxoboxEditReason.NoCitation);
        }
        if (result.Text == text || !ChangesOnlyInside(edited, result.Text, editedBox.Span)
            || Plan(title, revisionId, result.Text, taxonId).Bucket != TaxoboxEditBucket.UpToDate) {
            return Skip(TaxoboxEditReason.NotStable);
        }

        // Where the article uses the reference, besides status_ref. A definition outside a list of
        // references is also a use: it stands after a sentence.
        var uses = name is null ? [] : References(s)
            .Where(r => r.Name == name && !statusRef!.Whole.Contains(r.Position) && (!r.IsDefinition || !InReferenceList(s, r.Position)))
            .Select(r => r.Position).Concat(ShortReferences(s, name)).Order().ToList();
        var held = new List<TaxoboxEditReason>();
        var comment = string.Join(" ", new[] { "status", "status_system", "status_ref" }.Select(box.Named).OfType<TemplateParameter>()
            .Select(p => p.Whole).Concat(reference.Form == StatusCitationForm.DefinedElsewhere ? [reference.Citation] : [])
            .SelectMany(span => CommentText().Matches(s.Original(span))).Select(m => m.Groups["text"].Value.Trim()).Where(c => c.Length > 0));
        if (comment.Length > 0) {
            held.Add(TaxoboxEditReason.EditorComment);
        }
        if (categoryChanged) {
            if (IsPossiblyExtinct(statusBefore) && !IsPossiblyExtinct(statusAfter)) {
                held.Add(TaxoboxEditReason.PossiblyExtinct);
            }
            if (IsExtinct(statusBefore) || IsExtinct(statusAfter)) {
                held.Add(TaxoboxEditReason.Extinct);
            }
            if (uses.Count > 0) {
                held.Add(TaxoboxEditReason.ReferenceUsedInText);
            }
        }
        if (citesLatest && string.Equals(Compact(statusBefore), codeAfter, StringComparison.OrdinalIgnoreCase)) {
            held.Add(TaxoboxEditReason.OnlyStatusSystem);
        }
        if (!citesLatest) {
            if (CitesElsewhere(s, latest.AssessmentId, statusRef!.Whole)) {
                held.Add(TaxoboxEditReason.LatestCitedElsewhere);
            }
            if (string.IsNullOrEmpty(parts?.Doi)) {
                held.Add(TaxoboxEditReason.CitationWithoutDoi);
            }
            if (reference.Template is { } replaced && (Value(s, replaced, "ref").Length > 0 || Value(s, replaced, "quote").Length > 0)) {
                held.Add(TaxoboxEditReason.CitationExtras);
            }
            if (reference.Form != StatusCitationForm.CiteIucn && reference.Template is null && s.Masked[reference.Citation.Start..reference.Citation.End] is var plain
                && PersonLink().IsMatch(plain)) {
                held.Add(TaxoboxEditReason.LinkedAuthors);
            }
        }
        var (before, after) = (finding.Before, finding.After ?? finding.Before);
        if (reference.Form is StatusCitationForm.OtherTemplate or StatusCitationForm.PlainText) {
            before = _updater.Update(text).Findings.Single(f => f.Kind == StatusItemKind.Taxobox).Before;
        } else if (reference.Form == StatusCitationForm.DefinedElsewhere && !citesLatest) {
            before += $"\n…\n{DefinitionOf(s, name!)}";
            after += $"\n…\n{DefinitionOf(new WikitextScanner(result.Text), name!)}";
        }
        return basis with {
            Bucket = held.Count > 0 ? TaxoboxEditBucket.Held : TaxoboxEditBucket.Ready,
            Reasons = held,
            CitationChanged = !citesLatest,
            Comment = comment.Length > 0 ? comment : null,
            ReferenceUses = uses.Count,
            Sentences = categoryChanged ? uses.Select(at => SentenceBefore(s, at)).ToList() : [],
            OldCategoryInText = categoryChanged ? SentenceNaming(s, box.Span, codeBefore) : null,
            Before = before,
            After = after,
            NewText = result.Text,
            EditSummary = Summary(codeBefore, codeAfter, categoryChanged, !citesLatest, latest.YearPublished),
        };
    }

    // ---------------------------------------------------------------- the citation

    private TaxoboxEditReason? CitationProblem(WikitextScanner s, WikiTemplate cite, StatusTaxon taxon, AssessmentRow latest) {
        // The ids in the same order as StatusUpdater.CitesLatest: |article-number=, |id=, |url=, |doi=.
        var ids = new[] { "article-number", "id", "url", "doi" }.Select(name => AssessmentIds().Match(Value(s, cite, name))).FirstOrDefault(m => m.Success);
        if (ids is null || !long.TryParse(ids.Groups["t"].Value, out var citedTaxon) || !long.TryParse(ids.Groups["a"].Value, out var assessment) || assessment == 0) {
            return TaxoboxEditReason.CitesNoAssessment;
        }
        if (!SameTaxon(citedTaxon, taxon)) {
            return TaxoboxEditReason.CitesOtherTaxon;
        }
        if (_lookup.AssessmentScope(assessment) is not { } scope) {
            return TaxoboxEditReason.CitesUnknownAssessment;
        }
        if (scope != "Global") {
            return TaxoboxEditReason.CitesRegionalAssessment;
        }
        var year = Year().Match(Value(s, cite, "year") + " " + Value(s, cite, "date") + " " + Value(s, cite, "volume"));
        return year.Success && latest.YearPublished is { } latestYear && int.Parse(year.Value, CultureInfo.InvariantCulture) > latestYear
            ? TaxoboxEditReason.CitesNewerAssessment
            : null;
    }

    // Whether a cited taxon id is the taxon's, or the id IUCN had for it before giving it a new one
    // (the common frog was 58734 and is now 173101508). An id that led to this taxon under another
    // name may have been a wider or narrower species, so it does not count.
    private bool SameTaxon(long cited, StatusTaxon taxon) =>
        cited == taxon.TaxonId || (_lookup.GetTaxon(cited) is { } old && old.CurrentTaxonId == taxon.TaxonId
            && string.Equals(old.ScientificName, taxon.ScientificName, StringComparison.OrdinalIgnoreCase));

    // The same for a citation that is not {{cite iucn}}: every taxon id in it must be the taxon's,
    // and it must have the id of a global assessment.
    private TaxoboxEditReason? CitationProblem(WikitextScanner s, StatusReference reference, StatusTaxon taxon) {
        var ids = RedListIds().Matches(s.Masked[reference.Citation.Start..reference.Citation.End]);
        if (ids.Count == 0) {
            return TaxoboxEditReason.CitesNoAssessment;
        }
        if (ids.Any(m => !long.TryParse(m.Groups["t"].Value, out var t) || !SameTaxon(t, taxon))) {
            return TaxoboxEditReason.CitesOtherTaxon;
        }
        // "/details/6235/0" gives the taxon only.
        var assessments = CitedIds(s, reference);
        if (assessments.Count == 0) {
            return TaxoboxEditReason.CitesNoAssessment;
        }
        var scopes = assessments.Select(_lookup.AssessmentScope).OfType<string>().ToList();
        return scopes.Count == 0 ? TaxoboxEditReason.CitesUnknownAssessment
            : scopes.Any(scope => scope != "Global") ? TaxoboxEditReason.CitesRegionalAssessment
            : null;
    }

    private static List<long> CitedIds(WikitextScanner s, StatusReference reference) =>
        RedListIds().Matches(s.Masked[reference.Citation.Start..reference.Citation.End])
            .Select(m => long.TryParse(m.Groups["a"].Value, out var a) ? a : 0).Where(a => a != 0).Distinct().ToList();

    /// The reference status_ref shows. Citation: the text that a new {{cite iucn}} replaces.
    /// Template: the citation template, when Citation is one template.
    private sealed record StatusReference(StatusCitationForm Form, string? Name, TextSpan Citation, WikiTemplate? Template);

    private static (StatusReference? Reference, TaxoboxEditReason? Problem) FindReference(WikitextScanner s, TemplateParameter statusRef) {
        var core = s.Core(statusRef.Value);
        var text = s.Masked[core.Start..core.End];
        if (RefReuse().IsMatch(text)) {
            if (RefTag().Count(text) != 1 || RefName(text) is not { } name
                || RefTag().Matches(s.Masked).FirstOrDefault(m => !m.Value.EndsWith("/>", StringComparison.Ordinal) && RefName(m.Value) == name) is not { } opening) {
                return (null, TaxoboxEditReason.ReferenceElsewhere);
            }
            var start = opening.Index + opening.Length;
            var end = s.Masked.IndexOf("</ref", start, StringComparison.OrdinalIgnoreCase);
            if (end < 0) {
                return (null, TaxoboxEditReason.ReferenceElsewhere);
            }
            var (defined, problem) = ReadCitation(s, new TextSpan(start, end), name);
            return (defined is null ? null : defined with { Form = StatusCitationForm.DefinedElsewhere }, problem);
        }
        // Exactly one <ref ...>...</ref>, which many bird articles follow with "(Global)".
        if (OneReference().Match(text) is not { Success: true } one) {
            return (null, s.TemplatesWithin(statusRef.Value).Any(t => t.Name == "cite iucn") ? TaxoboxEditReason.MoreThanOneCitation : TaxoboxEditReason.OtherCitation);
        }
        var content = one.Groups["content"];
        return ReadCitation(s, new TextSpan(core.Start + content.Index, core.Start + content.Index + content.Length), RefName(one.Groups["tag"].Value));
    }

    private static (StatusReference? Reference, TaxoboxEditReason? Problem) ReadCitation(WikitextScanner s, TextSpan content, string? name) {
        var core = s.Core(content);
        var templates = s.TemplatesWithin(content).ToList();
        if (templates.FirstOrDefault(t => t.Name == "cite iucn") is { } cite) {
            return cite.Span.Start == core.Start && s.Masked[cite.Span.End..core.End].Trim() is "" or "."
                ? (new StatusReference(StatusCitationForm.CiteIucn, name, cite.Span, cite), null)
                : (null, TaxoboxEditReason.MoreThanOneCitation);
        }
        var text = s.Masked[core.Start..core.End];
        if (!RedListSource().IsMatch(text)) {
            return (null, TaxoboxEditReason.OtherCitation);
        }
        if (templates.FirstOrDefault(t => t.Span.Start == core.Start && CitationTemplates.Contains(t.Name)) is { } other) {
            return s.Masked[other.Span.End..core.End].Trim() is "" or "."
                ? (new StatusReference(StatusCitationForm.OtherTemplate, name, other.Span, other), null)
                : (null, TaxoboxEditReason.MoreThanOneCitation);
        }
        // Plain text. {{doi}} and {{webarchive}} are part of it; another template can be a second source.
        return templates.All(t => t.Name is "doi" or "webarchive") && !EditorsNote().IsMatch(text)
            ? (new StatusReference(StatusCitationForm.PlainText, name, core, null), null)
            : (null, TaxoboxEditReason.MoreThanOneCitation);
    }

    private static readonly HashSet<string> CitationTemplates = new(StringComparer.Ordinal) {
        "cite journal", "cite web", "cite report", "cite book", "citation", "cite",
    };

    private static string DefinitionOf(WikitextScanner s, string name) {
        var opening = RefTag().Matches(s.Masked).First(m => !m.Value.EndsWith("/>", StringComparison.Ordinal) && RefName(m.Value) == name);
        var end = s.Masked.IndexOf("</ref", opening.Index, StringComparison.OrdinalIgnoreCase);
        return s.Original(new TextSpan(opening.Index, s.Masked.IndexOf('>', end) + 1));
    }

    // {{reflist|refs=<ref name="X">...</ref>}} or <references>...</references>.
    private static bool InReferenceList(WikitextScanner s, int position) =>
        s.Templates.Any(t => t.Name is "reflist" or "references" or "refs" or "ref-list" && t.Span.Contains(position))
        || ReferencesElement().Matches(s.Masked).Any(m => m.Index < position && position < m.Index + m.Length);

    private static bool CitesElsewhere(WikitextScanner s, long assessmentId, TextSpan statusRef) =>
        AssessmentIds().Matches(s.Masked).Any(m => !statusRef.Contains(m.Index) && m.Groups["a"].Value == assessmentId.ToString(CultureInfo.InvariantCulture));

    private sealed record Reference(string Name, bool IsDefinition, int Position);

    // Every <ref name="X">...</ref> (IsDefinition) and <ref name="X"/> in the text.
    private static IEnumerable<Reference> References(WikitextScanner s) {
        foreach (Match m in RefTag().Matches(s.Masked)) {
            if (RefName(m.Value) is { } name) {
                yield return new Reference(name, !m.Value.EndsWith("/>", StringComparison.Ordinal), m.Index);
            }
        }
    }

    // {{r|X}} and {{r|X|Y}}, which write <ref name="X"/><ref name="Y"/>.
    private static IEnumerable<int> ShortReferences(WikitextScanner s, string name) =>
        s.Templates.Where(t => t.Name is "r" or "ref r" or "refname" && t.Parameters.Any(p => s.CoreText(p.Value).Trim('"') == name)).Select(t => t.Span.Start);

    private static string? RefName(string tag) =>
        RefNameAttribute().Match(tag) is { Success: true } m ? Compact(m.Groups["q"].Success ? m.Groups["q"].Value : m.Groups["n"].Value, " ").Trim() : null;

    // ---------------------------------------------------------------- categories

    private static bool IsIucnSystem(string system) => Compact(system).ToUpperInvariant() is "IUCN3.1" or "IUCN2.3";

    // The category Module:Conservation status shows: under IUCN2.3 it reads NT, LC and CD as LR/nt,
    // LR/lc and LR/cd, so changing one to the other changes nothing a reader sees.
    private static string DisplayedCode(string status, string system) {
        var code = Compact(status).ToUpperInvariant();
        if (code.StartsWith("LR/", StringComparison.Ordinal)) {
            return "LR/" + code[3..].ToLowerInvariant();
        }
        return code is "NT" or "LC" or "CD" && Compact(system).Equals("IUCN2.3", StringComparison.OrdinalIgnoreCase) ? "LR/" + code.ToLowerInvariant() : code;
    }

    private static bool IsExtinct(string code) => code.Trim().ToUpperInvariant() is "EX" or "EW";
    private static bool IsPossiblyExtinct(string code) => code.Trim().ToUpperInvariant() is "PE" or "PEW";

    // ---------------------------------------------------------------- the article's text

    // The text just before a reference, back to the start of its sentence, without references and markup.
    private static string SentenceBefore(WikitextScanner s, int position) {
        var start = Math.Max(0, position - 1_200);
        var text = Plain(s.Masked[start..position]);
        var line = text[(text.TrimEnd().LastIndexOf('\n') + 1)..].Trim();
        var breaks = SentenceBreak().Matches(line);
        var sentence = breaks.Count > 0 ? line[(breaks[^1].Index + 1)..].Trim() : line;
        return sentence.Length > MaxSentence ? "…" + sentence[^MaxSentence..] : sentence;
    }

    private static string? SentenceNaming(WikitextScanner s, TextSpan box, string code) {
        if (CategoryWords(code) is not { } words) {
            return null;
        }
        var text = Plain(s.Masked[box.End..]);
        foreach (var line in text.Split('\n')) {
            foreach (var sentence in SentenceBreak().Split(line)) {
                if (sentence.Length is > 0 and < 2_000 && words.IsMatch(sentence) && !sentence.Contains("Category:", StringComparison.Ordinal)) {
                    var trimmed = sentence.Trim();
                    return trimmed.Length > MaxSentence ? trimmed[..MaxSentence] + "…" : trimmed;
                }
            }
        }
        return null;
    }

    private static Regex? CategoryWords(string code) => code.Trim().ToUpperInvariant() switch {
        "LC" or "LR/LC" => LeastConcern(),
        "NT" or "LR/NT" => NearThreatened(),
        "VU" => Vulnerable(),
        "EN" => Endangered(),
        "CR" or "PE" or "PEW" => CriticallyEndangered(),
        "DD" => DataDeficient(),
        "EX" or "EW" => ExtinctWord(),
        _ => null,
    };

    private static string Plain(string wikitext) {
        var text = RefElement().Replace(wikitext, string.Empty);
        text = RefTag().Replace(text, string.Empty);
        for (var i = 0; i < 4; i++) {
            text = InnerTemplate().Replace(text, string.Empty);
        }
        text = LabelledLink().Replace(text, "$1");
        return text.Replace("[[", string.Empty).Replace("]]", string.Empty).Replace("'''", string.Empty).Replace("''", string.Empty);
    }

    // ---------------------------------------------------------------- the edit summary

    internal const string TaskLink = "[[Wikipedia:Bots/Requests for approval/Beastie Bot|bot task]]";

    private string Summary(string before, string after, bool categoryChanged, bool citationChanged, int? year) {
        var list = _release is null ? "IUCN Red List" : $"IUCN Red List {_release}";
        var assessment = year is { } y ? $"{y} assessment" : "latest assessment";
        var what = categoryChanged
            ? $"status {before} → {after} ({assessment})" + (citationChanged ? "; citation updated" : string.Empty)
            : citationChanged ? $"citation updated to the {assessment}; status is still {after}"
            : "status_system corrected";
        return $"{list}: {what} ({TaskLink})";
    }

    // ---------------------------------------------------------------- helpers

    private static string Value(WikitextScanner s, WikiTemplate template, string name) => template.Named(name) is { } p ? s.CoreText(p.Value) : string.Empty;

    private static string Compact(string text, string with = "") => Whitespace().Replace(text, with);

    // Whether everything that differs between the texts lies inside the span of the old text.
    internal static bool ChangesOnlyInside(string before, string after, TextSpan span) =>
        after.Length >= span.Start + (before.Length - span.End)
        && string.CompareOrdinal(before, 0, after, 0, span.Start) == 0
        && string.CompareOrdinal(before, span.End, after, after.Length - (before.Length - span.End), before.Length - span.End) == 0;

    [GeneratedRegex(@"\s+")]
    private static partial Regex Whitespace();

    [GeneratedRegex(@"<!--(?<text>.*?)-->", RegexOptions.Singleline)]
    private static partial Regex CommentText();

    [GeneratedRegex(@"^(?:<ref\b[^<>]*/>\s*)+$", RegexOptions.IgnoreCase)]
    private static partial Regex RefReuse();

    [GeneratedRegex(@"^(?<tag><ref\b[^<>]*(?<!/)>)(?<content>(?:(?!</?ref\b).)*)</ref\s*>(?:\s*\(Global\))?$", RegexOptions.IgnoreCase | RegexOptions.Singleline)]
    private static partial Regex OneReference();

    [GeneratedRegex(@"<references\b[^<>]*(?<!/)>.*?</references\s*>", RegexOptions.IgnoreCase | RegexOptions.Singleline)]
    private static partial Regex ReferencesElement();

    // Something only a citation of the IUCN Red List has: its site, its DOIs, or "e.T22680500A90008182".
    [GeneratedRegex(@"iucnredlist\.org/|\bIUCN\.UK\.[\d.-]+\.RLTS\.|\be\.T\d+A\d+", RegexOptions.IgnoreCase)]
    private static partial Regex RedListSource();

    [GeneratedRegex(@"\bT(?<t>\d+)A(?<a>\d+)|iucnredlist\.org/(?:[\w-]+/)*?(?:species|details)/(?<t>\d+)(?:/(?<a>\d+))?", RegexOptions.IgnoreCase)]
    private static partial Regex RedListIds();

    // "Listed as Vulnerable (VU A1c v2.3)", "Database entry includes a range map".
    [GeneratedRegex(@"\blisted as\b|\bdatabase entry\b|\bassessed as\b|\bsee also\b|\bincludes\b", RegexOptions.IgnoreCase)]
    private static partial Regex EditorsNote();

    // "[[species:Varol Tok|Tok V]]", "[[Jennifer C. Daltry|Daltry JC]]"; not "[[IUCN]]" or "[[IUCN Red List|Red List]]".
    [GeneratedRegex(@"\[\[(?![^\]|]*(?:IUCN|Red ?List|BirdLife|Union for Conservation))[^\]|]*\|[^\]]*\]\]", RegexOptions.IgnoreCase)]
    private static partial Regex PersonLink();

    [GeneratedRegex(@"<ref\b[^<>]*>", RegexOptions.IgnoreCase)]
    private static partial Regex RefTag();

    [GeneratedRegex(@"<ref\b[^<>]*(?<!/)>.*?</ref\s*>", RegexOptions.IgnoreCase | RegexOptions.Singleline)]
    private static partial Regex RefElement();

    [GeneratedRegex(@"\bname\s*=\s*(?:(?<quote>[""'])(?<q>.*?)\k<quote>|(?<n>[^\s""'/>]+))", RegexOptions.IgnoreCase)]
    private static partial Regex RefNameAttribute();

    [GeneratedRegex(@"T(?<t>\d+)A(?<a>\d+)|/(?:species|details)/(?<t>\d+)/(?<a>\d+)", RegexOptions.IgnoreCase)]
    private static partial Regex AssessmentIds();

    [GeneratedRegex(@"\b(?:19|20)\d{2}\b")]
    private static partial Regex Year();

    [GeneratedRegex(@"(?<=[a-z\)\d][.!?])\s+(?=\p{Lu})")]
    private static partial Regex SentenceBreak();

    [GeneratedRegex(@"\{\{[^{}]*\}\}")]
    private static partial Regex InnerTemplate();

    [GeneratedRegex(@"\[\[(?:[^\[\]|]*\|)([^\[\]]*)\]\]")]
    private static partial Regex LabelledLink();

    [GeneratedRegex(@"\bleast[- ]concern", RegexOptions.IgnoreCase)]
    private static partial Regex LeastConcern();

    [GeneratedRegex(@"\bnear[- ]?threatened", RegexOptions.IgnoreCase)]
    private static partial Regex NearThreatened();

    [GeneratedRegex(@"\bvulnerable\b(?! to\b)", RegexOptions.IgnoreCase)]
    private static partial Regex Vulnerable();

    [GeneratedRegex(@"(?<!\bcritically[- ])\bendangered\b", RegexOptions.IgnoreCase)]
    private static partial Regex Endangered();

    [GeneratedRegex(@"\bcritically[- ]endangered\b", RegexOptions.IgnoreCase)]
    private static partial Regex CriticallyEndangered();

    [GeneratedRegex(@"\bdata[- ]deficient\b", RegexOptions.IgnoreCase)]
    private static partial Regex DataDeficient();

    [GeneratedRegex(@"\bextinct\b", RegexOptions.IgnoreCase)]
    private static partial Regex ExtinctWord();
}
