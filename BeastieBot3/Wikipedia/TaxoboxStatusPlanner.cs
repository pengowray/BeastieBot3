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
// status_ref is one <ref> with one {{cite iucn}} of a global assessment of that taxon. Everything
// else is skipped with a reason. See TaxoboxEditReason for the edits that are held.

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
    /// status_ref is only <ref name="X"/>; the citation is elsewhere in the article.
    ReferenceElsewhere,
    /// status_ref has another citation than {{cite iucn}}: {{cite journal}}, {{cite web}}, plain text.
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
    /// An editor left a comment in one of the status parameters, such as "the 2024 assessment is for
    /// the species before it was split" (TaxoboxEditPlan.Comment).
    EditorComment,
    /// The status becomes PE or PEW (possibly extinct), or stops being one of them.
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
        var cite = statusRef is null ? null : s.TemplatesWithin(statusRef.Value).FirstOrDefault(t => t.Name == "cite iucn");
        var cited = SiteBuild.SiteTaxoboxStatusReader.RefAssessmentId(refText, s.Masked);
        var parts = Site.Pages.IucnReference.ReadParts(latest.CitationJson);
        var citesLatest = cite is null ? cited == latest.AssessmentId : StatusUpdater.CitesLatest(s, cite, latest, parts);

        var (codeBefore, codeAfter) = (DisplayedCode(statusBefore, systemBefore), DisplayedCode(statusAfter, systemAfter));
        var categoryChanged = codeBefore != codeAfter;
        var systemChanged = !categoryChanged && !string.Equals(Compact(systemBefore), systemAfter, StringComparison.OrdinalIgnoreCase);
        var basis = Result(TaxoboxEditBucket.UpToDate) with {
            Taxon = taxon, StatusBefore = codeBefore, SystemBefore = systemBefore, StatusAfter = codeAfter, SystemAfter = systemAfter,
            CitedAssessment = cited, CategoryChanged = categoryChanged,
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
        if (RefReuse().IsMatch(refText)) {
            return Skip(TaxoboxEditReason.ReferenceElsewhere);
        }
        if (cite is null) {
            return Skip(TaxoboxEditReason.OtherCitation);
        }
        // Exactly <ref ...>{{cite iucn ...}}</ref>, which many bird articles follow with "(Global)".
        var core = s.Core(statusRef!.Value);
        if (!RefOpening().IsMatch(s.Masked[core.Start..cite.Span.Start]) || !RefClosing().IsMatch(s.Masked[cite.Span.End..core.End])) {
            return Skip(TaxoboxEditReason.MoreThanOneCitation);
        }
        if (cited is null) {
            return Skip(TaxoboxEditReason.CitesNoAssessment);
        }
        if (!citesLatest && CitationProblem(s, cite, taxon, latest) is { } problem) {
            return Skip(problem);
        }
        var name = RefName(s.Masked[core.Start..cite.Span.Start]);
        if (name is not null && References(s).Count(r => r.Name == name && r.IsDefinition) > 1) {
            return Skip(TaxoboxEditReason.ReferenceDefinedTwice);
        }

        var result = _updater.Update(text);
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
        if (finding.Outcome != StatusOutcome.Updated || !ChangesOnlyInside(text, result.Text, box.Span)
            || Plan(title, revisionId, result.Text, taxonId).Bucket != TaxoboxEditBucket.UpToDate) {
            return Skip(TaxoboxEditReason.NotStable);
        }

        var uses = name is null ? [] : References(s).Where(r => r.Name == name && !r.IsDefinition).Select(r => r.Position)
            .Concat(ShortReferences(s, name)).Order().ToList();
        var held = new List<TaxoboxEditReason>();
        var comment = string.Join(" ", new[] { "status", "status_system", "status_ref" }.Select(box.Named).OfType<TemplateParameter>()
            .SelectMany(p => CommentText().Matches(s.Original(p.Whole))).Select(m => m.Groups["text"].Value.Trim()).Where(c => c.Length > 0));
        if (comment.Length > 0) {
            held.Add(TaxoboxEditReason.EditorComment);
        }
        if (categoryChanged) {
            if (IsPossiblyExtinct(statusBefore) != IsPossiblyExtinct(statusAfter)) {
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
        if (!citesLatest && CitesElsewhere(s, latest.AssessmentId, statusRef.Whole)) {
            held.Add(TaxoboxEditReason.LatestCitedElsewhere);
        }
        return basis with {
            Bucket = held.Count > 0 ? TaxoboxEditBucket.Held : TaxoboxEditBucket.Ready,
            Reasons = held,
            CitationChanged = !citesLatest,
            Comment = comment.Length > 0 ? comment : null,
            ReferenceUses = uses.Count,
            Sentences = categoryChanged ? uses.Select(at => SentenceBefore(s, at)).ToList() : [],
            OldCategoryInText = categoryChanged ? SentenceNaming(s, box.Span, codeBefore) : null,
            Before = finding.Before,
            After = finding.After,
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

    [GeneratedRegex(@"^<ref\b[^<>]*(?<!/)>\s*$", RegexOptions.IgnoreCase)]
    private static partial Regex RefOpening();

    [GeneratedRegex(@"^\s*\.?\s*</ref\s*>(?:\s*\(Global\))?$", RegexOptions.IgnoreCase)]
    private static partial Regex RefClosing();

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
