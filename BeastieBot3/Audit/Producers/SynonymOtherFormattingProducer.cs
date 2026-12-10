using System.Collections.Generic;
using System.Linq;
using BeastieBot3.Audit.Model;

// Synonym names whose stored text carries a non-whitespace irregularity: HTML markup, a stray HTML
// entity, curly/typographic quotes where straight quotes are the norm, or an unusual character or
// encoding artefact. Plain non-ASCII letters (accents, ñ, ü) are deliberately not flagged. The
// summary gives a percentage of all synonyms for each kind and makes the case for whether HTML use
// is consistent. The companion SynonymWhitespaceProducer covers whitespace; a synonym with both
// kinds appears in both lists. Reads SynonymFormattingScan.

namespace BeastieBot3.Audit.Producers;

internal sealed class SynonymOtherFormattingProducer : IAuditReportProducer {
    public string Id => "synonym-markup";

    public AuditReport? Produce(AuditContext ctx) {
        var conn = ctx.IucnApiCacheOrNull();
        if (conn is null || !AuditContext.ObjectExists(conn, "taxa")) {
            return null;
        }

        var scan = SynonymFormattingScan.Scan(conn, ctx);

        var findings = new List<AuditFinding>();
        var perSynonym = new List<IReadOnlyList<SynonymIssue>>();
        long htmlCount = 0;
        foreach (var r in scan.Records) {
            var shown = r.Issues.Where(i => !SynonymIssues.IsWhitespace(i)).ToList();
            if (shown.Count == 0) {
                continue;
            }
            findings.Add(SynonymFormattingScan.BuildFinding(r, Id, shown, r.Suggested));
            perSynonym.Add(shown);
            if (shown.Contains(SynonymIssue.HtmlMarkup) || shown.Contains(SynonymIssue.HtmlEntity)) {
                htmlCount++;
            }
        }

        var ordered = findings
            .OrderByDescending(f => f.SeverityTier)
            .ThenBy(f => f.TaxonId)
            .ThenBy(f => f.CurrentValue, System.StringComparer.OrdinalIgnoreCase)
            .ToList();

        return new AuditReport {
            Id = Id,
            SectionId = "text",
            Title = "Synonym names with markup or unusual characters",
            Action = ActionClass.Mechanical,
            CsvIsPatch = true,
            DataSourceLabel = "IUCN API (taxon synonyms)",
            Blurb = "Synonym names containing HTML markup, stray HTML entities, or typographic quotes, each with a cleaned plain-text suggestion.",
            Summary =
                "The table below lists synonym names that contain HTML markup (a tag such as <i>), an HTML entity (such as &amp;), curly or typographic quotes, or an unusual character or encoding (a soft hyphen, zero-width character, replacement character or control character); accented letters such as é, ñ and ü are not flagged. The Synonym (fixed) column shows each name with tags removed, entities decoded, quotes straightened and whitespace tidied. " +
                "Whitespace is checked on the page [Synonym names with whitespace irregularities](synonym-whitespace.html), so a synonym can be on both pages. The table “Issues by kind” has a row for every check, including checks that found nothing. " +
                "\n\n" +
                "### Why it matters\n\n" +
                "Markup and encoding artefacts in a synonym appear verbatim in search results and exports, and they stop the synonym from matching the clean text other databases hold. " +
                "\n\n" +
                "### Suggestion\n\n" +
                "Apply the cleaned suggestion: strip the markup, decode the stray entity, and replace typographic quotes with straight ones. Review case by case where a character may be intentional.",
            Columns = new List<AuditColumn> {
                AuditColumns.ScientificName("Accepted taxon"),
                AuditColumns.Field(),
                AuditColumns.CurrentValue("Synonym (current)", AuditColumnType.Whitespace),
                AuditColumns.SuggestedValue("Synonym (fixed)", AuditColumnType.Code),
                AuditColumns.IssueType("Issue"),
                AuditColumns.Status(),
                AuditColumns.Group(),
                AuditColumns.Class(csvOnly: true),
                AuditColumns.Family(csvOnly: true),
                AuditColumns.TaxonId(),
                AuditColumns.AssessmentId(),
                AuditColumns.RedlistLink(),
            },
            Findings = ordered,
            SummaryTables = new List<AuditSummaryTable> {
                SynonymSummary.ByIssueTypeWithPercent("Issues by kind", SynonymIssues.Other, perSynonym, scan.TotalSynonyms,
                    "Each kind is counted once per synonym and shown as a share of every synonym examined. Because one synonym can have several types of issue, the kinds may add up to more than the distinct total."),
                SynonymSummary.HtmlPresence(scan.TotalSynonyms, htmlCount),
            },
        };
    }
}
