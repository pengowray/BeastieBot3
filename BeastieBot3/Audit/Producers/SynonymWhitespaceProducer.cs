using System.Collections.Generic;
using System.Linq;
using BeastieBot3.Audit.Model;

// Synonym names whose stored text carries a whitespace irregularity: leading or trailing spaces,
// double spaces, non-breaking or control whitespace, a space inside parentheses or before a comma,
// or a blank value. Each whitespace problem is counted separately in the summary, with a distinct
// total (a synonym can carry several). The companion SynonymOtherFormattingProducer covers markup
// and unusual characters; a synonym with both kinds appears in both lists. Reads SynonymFormattingScan.

namespace BeastieBot3.Audit.Producers;

internal sealed class SynonymWhitespaceProducer : IAuditReportProducer {
    public string Id => "synonym-whitespace";

    public AuditReport? Produce(AuditContext ctx) {
        var conn = ctx.IucnApiCacheOrNull();
        if (conn is null || !AuditContext.ObjectExists(conn, "taxa")) {
            return null;
        }

        var scan = SynonymFormattingScan.Scan(conn, ctx);

        var findings = new List<AuditFinding>();
        var perSynonym = new List<IReadOnlyList<SynonymIssue>>();
        foreach (var r in scan.Records) {
            var shown = r.Issues.Where(SynonymIssues.IsWhitespace).ToList();
            if (shown.Count == 0) {
                continue;
            }
            findings.Add(SynonymFormattingScan.BuildFinding(r, Id, shown, r.Suggested));
            perSynonym.Add(shown);
        }

        var ordered = findings
            .OrderByDescending(f => f.SeverityTier)
            .ThenBy(f => f.TaxonId)
            .ThenBy(f => f.CurrentValue, System.StringComparer.OrdinalIgnoreCase)
            .ToList();

        return new AuditReport {
            Id = Id,
            SectionId = "text",
            Title = "Synonym names with whitespace irregularities",
            Action = ActionClass.Mechanical,
            CsvIsPatch = true,
            DataSourceLabel = "IUCN API (taxon synonyms)",
            Blurb = "Synonym names with stray whitespace (leading, trailing, doubled, or non-breaking), each with a whitespace-normalised suggestion.",
            Summary =
                "The table below lists synonym names with whitespace irregularities, and the Synonym (fixed) column shows each name with the whitespace tidied. " +
                "In the Synonym (current) column, whitespace is drawn with marks that are not part of the stored name: · for a space, ⍽ for a non-breaking space, → for a tab, ↵ for a carriage return and ¶ for a line break. A blank value is shown as (empty).\n\n" +
                "### Why it matters\n\n" +
                "Synonyms are a main route by which users and other databases reach the accepted name. Stray whitespace in a synonym breaks exact-match lookups and search, so a lookup that should succeed comes back empty.\n\n" +
                "### Suggestion\n\n" +
                "Apply the whitespace-normalised suggestion. These are low-risk tidy-ups that improve name matching and search.",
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
                SynonymSummary.ByIssueType("Whitespace issues by kind", SynonymIssues.Whitespace, perSynonym,
                    "A synonym that matches more than one kind is counted in each of those rows and once in the Total (distinct synonyms) row, so the rows add up to more than that total. A row with 0 means the check ran and matched no synonym."),
            },
        };
    }
}
