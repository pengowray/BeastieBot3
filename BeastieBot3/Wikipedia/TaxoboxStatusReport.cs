using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using CsvHelper;

// The files of `wikipedia plan-taxobox-status`, in one folder:
//   summary.md         how many articles the bot would edit, hold and skip, and why;
//   edits.csv          every edit that is ready;
//   held.csv           every edit the bot leaves for a person to check, with the sentences it affects;
//   skipped.csv        every out-of-date article the bot would leave alone, with the reason;
//   changes.jsonl      the taxobox lines before and after each ready and held edit, one article per line;
//   samples.wikitext   randomly chosen edits for the bot request's page on Wikipedia.

namespace BeastieBot3.Wikipedia;

internal sealed class TaxoboxStatusReport {
    private const int SamplesPerKind = 4;

    private readonly IReadOnlyList<TaxoboxEditPlan> _plans;
    private readonly string? _release;
    private readonly string _siteBuilt;
    private readonly int _notDownloaded;

    /// notDownloaded: taxa whose article is not in the Wikipedia cache.
    public TaxoboxStatusReport(IReadOnlyList<TaxoboxEditPlan> plans, string? release, string siteBuilt, int notDownloaded) {
        _plans = plans;
        _release = release;
        _siteBuilt = siteBuilt;
        _notDownloaded = notDownloaded;
    }

    private IEnumerable<TaxoboxEditPlan> In(TaxoboxEditBucket bucket) => _plans.Where(p => p.Bucket == bucket);

    public IReadOnlyList<string> Write(string directory) {
        Directory.CreateDirectory(directory);
        var files = new List<string>();
        string At(string name) {
            files.Add(Path.Combine(directory, name));
            return files[^1];
        }
        File.WriteAllText(At("summary.md"), Summary(), new UTF8Encoding(false));
        File.WriteAllText(At("samples.wikitext"), Samples(), new UTF8Encoding(false));
        WriteCsv(At("edits.csv"), In(TaxoboxEditBucket.Ready), withReason: false);
        WriteCsv(At("held.csv"), In(TaxoboxEditBucket.Held), withReason: true);
        WriteCsv(At("skipped.csv"), In(TaxoboxEditBucket.Skipped), withReason: true);
        WriteChanges(At("changes.jsonl"));
        return files;
    }

    // ---------------------------------------------------------------- summary.md

    internal string Summary() {
        var sb = new StringBuilder();
        var ready = In(TaxoboxEditBucket.Ready).ToList();
        var held = In(TaxoboxEditBucket.Held).ToList();
        var skipped = In(TaxoboxEditBucket.Skipped).ToList();
        sb.Append($"# Taxobox IUCN status edits for Red List {_release ?? "(unknown release)"}\n\n");
        sb.Append("Wikipedia was not edited. These are the edits Beastie Bot would make to the downloaded copies of the articles.\n\n");
        sb.Append($"- Species site database built: {_siteBuilt}\n");
        sb.Append($"- Articles checked: {N(_plans.Count)}\n");
        if (_notDownloaded > 0) {
            sb.Append($"- Articles not in the Wikipedia cache: {N(_notDownloaded)}\n");
        }
        sb.Append("\n| Result | Articles | List |\n|---|---:|---|\n");
        sb.Append($"| Edit is ready | {N(ready.Count)} | edits.csv |\n");
        sb.Append($"| Left for people to check | {N(held.Count)} | held.csv |\n");
        sb.Append($"| Out of date, skipped | {N(skipped.Count)} | skipped.csv |\n");
        sb.Append($"| Up to date | {N(In(TaxoboxEditBucket.UpToDate).Count(p => p.CitedAssessment is not null))} | |\n");
        sb.Append($"| Category is right; the reference has no IUCN assessment ID, so it was not checked | {N(In(TaxoboxEditBucket.UpToDate).Count(p => p.CitedAssessment is null))} | |\n");
        sb.Append($"| No IUCN status in the taxobox | {N(In(TaxoboxEditBucket.NoIucnStatus).Count())} | |\n");

        sb.Append("\n## Ready edits\n\n| What changes | Articles |\n|---|---:|\n");
        sb.Append($"| Category and citation | {N(ready.Count(p => p is { CategoryChanged: true, CitationChanged: true }))} |\n");
        sb.Append($"| Category only: the article already cites the latest assessment | {N(ready.Count(p => p is { CategoryChanged: true, CitationChanged: false }))} |\n");
        sb.Append($"| Citation only: the category is still right | {N(ready.Count(p => !p.CategoryChanged))} |\n");
        sb.Append($"\nOf the citation-only edits, {N(ready.Count(p => !p.CategoryChanged && p.ReferenceUses > 0))} are in articles whose text uses the same reference. Those sentences would cite the new assessment too.\n");
        sb.Append($"\nOf the category edits, {N(ready.Count(p => p.OldCategoryInText is not null))} are in articles whose text also names the old category. The bot does not change the text (column text_names_old_category in edits.csv).\n");

        sb.Append("\n### How the article cites the old assessment\n\nThe new citation is {{cite iucn}} in all of them.\n\n| Form | Ready | Left for people |\n|---|---:|---:|\n");
        foreach (var form in Enum.GetValues<StatusCitationForm>()) {
            int Count(List<TaxoboxEditPlan> plans) => plans.Count(p => p.Form == form && p.CitationChanged);
            sb.Append($"| {Describe(form)} | {N(Count(ready))} | {N(Count(held))} |\n");
        }

        sb.Append("\n## Left for people to check\n\nAn article can have more than one reason.\n\n| Reason | Articles |\n|---|---:|\n");
        AppendReasons(sb, held);
        sb.Append("\n## Skipped\n\n| Reason | Articles |\n|---|---:|\n");
        AppendReasons(sb, skipped);

        sb.Append("\n## Category changes\n\nReady edits and edits left for people to check.\n\n| From | To | Articles |\n|---|---|---:|\n");
        foreach (var g in ready.Concat(held).Where(p => p.CategoryChanged).GroupBy(p => (From: p.StatusBefore!, To: p.StatusAfter!)).OrderByDescending(g => g.Count()).ThenBy(g => g.Key.From, StringComparer.Ordinal).ThenBy(g => g.Key.To, StringComparer.Ordinal)) {
            sb.Append($"| {g.Key.From} | {g.Key.To} | {N(g.Count())} |\n");
        }
        return sb.ToString();
    }

    private static void AppendReasons(StringBuilder sb, IReadOnlyList<TaxoboxEditPlan> plans) {
        foreach (var g in plans.SelectMany(p => p.Reasons).GroupBy(r => r).OrderByDescending(g => g.Count())) {
            sb.Append($"| {Describe(g.Key)} | {N(g.Count())} |\n");
        }
    }

    internal static string Describe(StatusCitationForm form) => form switch {
        StatusCitationForm.CiteIucn => "{{cite iucn}} in status_ref",
        StatusCitationForm.OtherTemplate => "Another citation template in status_ref, such as {{cite journal}}",
        StatusCitationForm.PlainText => "Plain text in status_ref",
        StatusCitationForm.DefinedElsewhere => "A named reference defined elsewhere in the article",
        _ => form.ToString(),
    };

    internal static string Describe(TaxoboxEditReason reason) => reason switch {
        TaxoboxEditReason.BotsExcluded => "The page opts out of bot edits ({{nobots}} or {{bots}})",
        TaxoboxEditReason.InUse => "The page is marked {{in use}} or {{under construction}}",
        TaxoboxEditReason.SeveralTaxoboxes => "The article has two or more taxoboxes",
        TaxoboxEditReason.StatusNotRead => "The status is not an IUCN category, or a status parameter appears twice",
        TaxoboxEditReason.TaxonNotMatched => "The taxobox's scientific name is not IUCN's current name for the taxon",
        TaxoboxEditReason.NoReference => "status_ref is empty or missing",
        TaxoboxEditReason.ReferenceElsewhere => "status_ref names a reference that the article does not define, or names several",
        TaxoboxEditReason.OtherCitation => "The reference does not link to the IUCN Red List, or is not in <ref> tags",
        TaxoboxEditReason.MoreThanOneCitation => "The reference has something besides one IUCN citation, such as a second source or a note",
        TaxoboxEditReason.CitesNoAssessment => "The citation has no IUCN assessment ID",
        TaxoboxEditReason.CitesOtherTaxon => "The citation is for another taxon",
        TaxoboxEditReason.CitesUnknownAssessment => "The cited assessment ID is not in the species site's database",
        TaxoboxEditReason.CitesRegionalAssessment => "The citation is for a regional assessment",
        TaxoboxEditReason.CitesNewerAssessment => "The citation has a later year than the latest assessment",
        TaxoboxEditReason.ReferenceDefinedTwice => "The article defines the reference name twice",
        TaxoboxEditReason.NoCitation => "The species site has no citation for the latest assessment",
        TaxoboxEditReason.NotStable => "The edit failed a safety check",
        TaxoboxEditReason.EditorComment => "An editor left a comment in the status parameters",
        TaxoboxEditReason.LinkedAuthors => "The plain-text citation links its authors, and the new citation would lose the links",
        TaxoboxEditReason.CitationExtras => "The old citation has |ref= or |quote=, and the new citation would lose it",
        TaxoboxEditReason.CitationWithoutDoi => "IUCN has no DOI for the latest assessment",
        TaxoboxEditReason.PossiblyExtinct => "The status is PE or PEW (possibly extinct) and changes to another category",
        TaxoboxEditReason.Extinct => "The status changes to or from EX or EW",
        TaxoboxEditReason.ReferenceUsedInText => "The category changes, and the article's text uses the same reference",
        TaxoboxEditReason.LatestCitedElsewhere => "The article already cites the latest assessment in another reference",
        TaxoboxEditReason.OnlyStatusSystem => "Only status_system changes (IUCN3.1 or IUCN2.3)",
        _ => reason.ToString(),
    };

    // ---------------------------------------------------------------- CSV and JSON

    private static void WriteCsv(string path, IEnumerable<TaxoboxEditPlan> plans, bool withReason) {
        using var writer = new StreamWriter(path, append: false, new UTF8Encoding(false));
        using var csv = new CsvWriter(writer, CultureInfo.InvariantCulture);
        string[] header = ["article", .. withReason ? ["reason"] : Array.Empty<string>(), "scientific_name", "taxon_id", "status_now", "status_new", "system_now",
            "system_new", "cited_assessment_now", "latest_assessment", "latest_year", "citation_changes", "citation_form", "reference_uses_in_text", "sentences_using_reference",
            "text_names_old_category", "editor_comment", "edit_summary", "revision_id"];
        foreach (var name in header) {
            csv.WriteField(name);
        }
        csv.NextRecord();
        foreach (var p in plans.OrderBy(p => p.Title, StringComparer.Ordinal)) {
            csv.WriteField(p.Title);
            if (withReason) {
                csv.WriteField(string.Join("; ", p.Reasons.Select(Describe)));
            }
            csv.WriteField(p.Taxon?.ScientificName);
            csv.WriteField(p.Taxon?.TaxonId);
            csv.WriteField(p.StatusBefore);
            csv.WriteField(p.StatusAfter);
            csv.WriteField(p.SystemBefore);
            csv.WriteField(p.SystemAfter);
            csv.WriteField(p.CitedAssessment);
            csv.WriteField(p.Taxon?.LatestGlobal?.AssessmentId);
            csv.WriteField(p.Taxon?.LatestGlobal?.YearPublished);
            csv.WriteField(p.CitationChanged ? "yes" : "no");
            csv.WriteField(p.Form);
            csv.WriteField(p.ReferenceUses);
            csv.WriteField(string.Join(" | ", p.Sentences));
            csv.WriteField(p.OldCategoryInText);
            csv.WriteField(p.Comment);
            csv.WriteField(p.EditSummary);
            csv.WriteField(p.RevisionId);
            csv.NextRecord();
        }
    }

    private static readonly JsonSerializerOptions Json = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    private void WriteChanges(string path) {
        using var writer = new StreamWriter(path, append: false, new UTF8Encoding(false));
        foreach (var p in _plans.Where(p => p.After is not null).OrderBy(p => p.Title, StringComparer.Ordinal)) {
            writer.WriteLine(JsonSerializer.Serialize(new {
                article = p.Title, revision = p.RevisionId, taxon = p.Taxon?.TaxonId, ready = p.Bucket == TaxoboxEditBucket.Ready, form = p.Form.ToString(),
                reasons = p.Reasons.Select(r => r.ToString()), summary = p.EditSummary, before = p.Before, after = p.After,
            }, Json));
        }
    }

    // ---------------------------------------------------------------- samples.wikitext

    internal string Samples() {
        var sb = new StringBuilder();
        var ready = In(TaxoboxEditBucket.Ready).ToList();
        sb.Append($"These edits were chosen at random from {N(ready.Count)} that are ready. They have not been made.\n");
        Append("Category and citation", p => p is { CategoryChanged: true, CitationChanged: true, Form: StatusCitationForm.CiteIucn });
        Append("Citation only", p => p is { CategoryChanged: false, Form: StatusCitationForm.CiteIucn });
        Append("Category only (the article already cites the latest assessment)", p => p is { CategoryChanged: true, CitationChanged: false });
        Append("Another citation template", p => p is { CitationChanged: true, Form: StatusCitationForm.OtherTemplate });
        Append("Plain-text citation", p => p is { CitationChanged: true, Form: StatusCitationForm.PlainText });
        Append("Reference defined elsewhere in the article", p => p is { CitationChanged: true, Form: StatusCitationForm.DefinedElsewhere });
        return sb.ToString();

        void Append(string heading, Func<TaxoboxEditPlan, bool> kind) {
            // The same articles every time, so a page that shows them can be checked again.
            var chosen = ready.Where(kind).OrderBy(p => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(p.Title))), StringComparer.Ordinal).Take(SamplesPerKind).ToList();
            if (chosen.Count == 0) {
                return;
            }
            sb.Append($"\n==== {heading} ====\n");
            foreach (var p in chosen) {
                sb.Append($"\n'''[[{p.Title}]]'''");
                if (p.RevisionId is { } revision) {
                    sb.Append($" ([[Special:PermanentLink/{revision}|revision {revision}]])");
                }
                sb.Append($"\n\nBefore:\n<syntaxhighlight lang=\"wikitext\">\n{p.Before}\n</syntaxhighlight>\nAfter:\n<syntaxhighlight lang=\"wikitext\">\n{p.After}\n</syntaxhighlight>\nEdit summary: <nowiki>{p.EditSummary}</nowiki>\n");
            }
        }
    }

    private static string N(int number) => number.ToString("N0", CultureInfo.InvariantCulture);
}
