using BeastieBot3.Shared.Wikitext;
using BeastieBot3.Site.Data;
using BeastieBot3.Site.Pages;

namespace BeastieBot3.Site.Update;

public sealed partial class StatusUpdater {
    // The citation that replaces a {{cite iucn}} of an older assessment, in status_ref or elsewhere:
    // {{cite iucn}} for the latest assessment, or {{cite Q}} for its Wikidata item when the reader
    // asked for it (StatusUpdateOptions.CiteQ) and the assessment has one. No <ref>: only the
    // template is replaced, inside whatever wraps it. replaced: the citation it replaces, whose style
    // it keeps with StatusUpdateOptions.KeepCitationStyle.
    public string ReplacementCitation(AssessmentRow latest, IucnCitationParts parts, WikitextScanner? s = null, WikiTemplate? replaced = null) {
        DateOnly? downloaded = parts.DownloadedAtUtc is { } at ? DateOnly.FromDateTime(at) : null;
        var options = WikitextOptions.Default.ToCiteIucnOptions(_today, downloaded) with { WrapInRef = false };
        if (_options.KeepCitationStyle && s is not null && replaced is not null) {
            options = InStyleOf(s, replaced, options);
        }
        return IucnReference.Render(_options.CiteQ ? ReferenceTemplate.CiteQ : ReferenceTemplate.CiteIucn, parts,
            latest.WikidataItemQid, latest.WikidataItemProperties, options,
            new CiteQOptions { AccessDate = downloaded, WrapInRef = false })!;
    }

    // Wikipedia:Citing sources (WP:CITEVAR) asks editors to keep the citation style an article has.
    private static CiteIucnOptions InStyleOf(WikitextScanner s, WikiTemplate cite, CiteIucnOptions options) {
        var values = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var p in cite.Parameters.Where(p => p.Name is not null)) {
            var value = s.CoreText(p.Value);
            if (value.Length > 0) {
                values.TryAdd(WikitextScanner.NormalizeParameterName(p.Name!), value);
            }
        }
        string? First(params string[] names) => names.Select(n => values.GetValueOrDefault(n)).FirstOrDefault(v => v is not null);
        var links = new Dictionary<string, string>(StringComparer.Ordinal);
        for (var n = 1; n <= values.Count; n++) {
            // "|author=" and "|author1=" are the same parameter; so are "|author-link1=" and "|author1-link=".
            string[] With(string before, string after = "") => n == 1 ? [$"{before}1{after}", before + after] : [$"{before}{n}{after}"];
            var link = First([.. With("author-link"), .. With("authorlink"), .. With("author", "-link")]);
            var name = First([.. With("author"), .. With("author", "-last"), .. With("last")]);
            var given = First([.. With("first"), .. With("author", "-first")]);
            if (link is not null && name is not null) {
                links.TryAdd(CiteIucnRenderer.AuthorKey(name + given), link);
            }
        }
        return options with {
            AuthorStyle = values.Keys.Any(k => k is "last" or "last1" or "author-last" or "author1-last") ? CiteAuthorStyle.LastFirst : CiteAuthorStyle.AuthorN,
            NameListStyleAmp = values.GetValueOrDefault("name-list-style") is "amp" or "ampersand" or "&",
            DisplayAuthors = int.TryParse(values.GetValueOrDefault("display-authors"), out var shown) && shown > 0 ? shown : null,
            AuthorLinks = links.Count > 0 ? links : null,
        };
    }
}
