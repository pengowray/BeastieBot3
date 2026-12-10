using BeastieBot3.Shared.SiteData;
using BeastieBot3.Site.Data;
using BeastieBot3.Site.Lists;

namespace BeastieBot3.Site.Pages;

/// A global assessment whose taxonomic notes name other taxa.
public sealed record NotesAssessment(long AssessmentId, int? Year);

/// What an entry of the list is.
public enum NotesEntryKind {
    /// A taxon in the release (Taxon).
    Taxon,
    /// A species of the Catalogue of Life or Wikidata that IUCN does not have (Extra).
    Extra,
    /// A subspecies or variety that another source lists under a species in the release (Taxon is the species).
    Infraspecific,
    /// A name no source has.
    NotFound,
}

/// A name as the notes write it. IsCommon: a common name, shown upright; else a scientific name.
public sealed record NotesWrittenName(string Text, bool IsCommon);

/// One thing named in the notes. Name: its scientific name (the taxon's, the extra species', the
/// subspecies' as its source writes it, or the notes' name with its abbreviations expanded).
/// NamesInNotes: the names the notes use for it that differ from the names the entry shows, in the
/// order of the rows; Assessments: the assessments whose notes name it, newest first; Order: its
/// place in the order the notes name them (newest assessment first, then the order of mention).
public sealed record NotesTaxonEntry(string Key, NotesEntryKind Kind, TaxonSummary? Taxon, ExtraSpeciesRow? Extra, string Name,
    IReadOnlyList<NotesWrittenName> NamesInNotes, IReadOnlyList<NotesAssessment> Assessments, int Order) {
    /// Its sort key by IUCN category: the most threatened first, then Data Deficient, then none,
    /// then the entries that are not taxa in the release.
    public int CategoryRank => Kind == NotesEntryKind.Taxon
        ? NotesTaxa.CategoryRank(Taxon!.Category, Taxon.PossiblyExtinct, Taxon.PossiblyExtinctInTheWild)
        : NotesTaxa.CategoryRank(null, false, false) + 1;

    /// For an Infraspecific entry, the sources that list it under the species (infraspecific_name.source).
    public IReadOnlyList<string> Sources { get; init; } = [];

    /// "variety" for a name with "var.", else "subspecies"; for an Infraspecific entry.
    public string InfraKind => Name.Contains(" var. ", StringComparison.Ordinal) ? "variety" : "subspecies";
}

/// One item of the list: the entry, the page's taxon (for the links to its assessments), and whether
/// the item lists the assessments whose notes name the taxon (not under an assessment's heading).
public sealed record NotesTaxonItem(NotesTaxonEntry Entry, long TaxonId, bool ShowAssessments);

/// The names of one assessment's notes, in the order the notes name them.
public sealed record NotesAssessmentGroup(NotesAssessment Assessment, IReadOnlyList<NotesTaxonEntry> Entries);

/// "Named in IUCN's taxonomic notes" on a taxon page: what the notes of the taxon's global
/// assessments name, one entry per taxon or name (ByTaxon) and one group per assessment
/// (ByAssessment). The page shows ByTaxon; site.js can show ByAssessment instead and sort the entries.
public sealed record NotesTaxa(long TaxonId, IReadOnlyList<NotesTaxonEntry> ByTaxon, IReadOnlyList<NotesAssessmentGroup> ByAssessment) {
    public bool IsEmpty => ByTaxon.Count == 0;

    /// The grouping choice is offered only when the notes of two or more assessments name taxa.
    public bool OffersGrouping => ByAssessment.Count > 1;

    /// The sort choice is offered only for three or more entries; one or two are read at a glance.
    public bool OffersSorting => ByTaxon.Count > 2;

    public bool OffersChoices => OffersSorting || OffersGrouping;

    /// rows: GetNotesNames's, newest assessment first and then in the order the notes name them.
    /// extras: the extra species of the rows that have one. Assessments published in the same year
    /// (an assessment and its errata or amended version) count as one, linked to the newest, so no
    /// year is listed twice. The rows that name one taxon (by its name, a synonym or a common name)
    /// are one entry.
    public static NotesTaxa Build(long taxonId, IReadOnlyList<NotesNameRow> rows, IReadOnlyDictionary<int, ExtraSpeciesRow>? extras = null) {
        var all = new List<Draft>();
        var index = new Dictionary<string, Draft>(StringComparer.Ordinal);
        var groups = new List<(NotesAssessment Assessment, List<Draft> Drafts)>();
        foreach (var row in rows) {
            var extra = row.ExtraId is { } id && extras is not null ? extras.GetValueOrDefault(id) : null;
            if (KindOf(row, extra) is not { } kind) {
                continue;
            }
            var key = kind switch {
                NotesEntryKind.Taxon => $"t{row.Taxon!.TaxonId}",
                NotesEntryKind.Extra => $"e{extra!.ExtraId}",
                NotesEntryKind.Infraspecific => "s" + SiteNameKey.Fold(row.Name),
                _ => "n" + SiteNameKey.Fold(row.Name),
            };
            if (groups.Count == 0 || !SameYear(groups[^1].Assessment, row)) {
                groups.Add((new NotesAssessment(row.AssessmentId, row.AssessmentYear), []));
            }
            var assessment = groups[^1].Assessment;
            var name = kind switch { NotesEntryKind.Taxon => row.Taxon!.ScientificName, NotesEntryKind.Extra => extra!.ScientificName, _ => row.Name };
            var shown = new[] { name, kind == NotesEntryKind.Taxon ? row.Taxon!.CommonNameEn : extra?.CommonNameEn };
            var written = shown.Any(s => s is not null && string.Equals(s, row.NameInNotes, StringComparison.OrdinalIgnoreCase))
                ? null
                : new NotesWrittenName(row.NameInNotes, row.NameType == "common");

            var inGroup = groups[^1].Drafts.Find(d => d.Key == key);
            if (inGroup is null) {
                groups[^1].Drafts.Add(inGroup = new Draft(key, kind, row.Taxon, extra, name));
            }
            inGroup.Add(written, assessment, row.Sources);
            if (!index.TryGetValue(key, out var entry)) {
                index[key] = entry = new Draft(key, kind, row.Taxon, extra, name);
                all.Add(entry);
            }
            entry.Add(written, assessment, row.Sources);
        }
        var order = all.Select((d, i) => (d.Key, i)).ToDictionary(p => p.Key, p => p.i, StringComparer.Ordinal);
        return new NotesTaxa(taxonId, all.Select(d => d.ToEntry(order[d.Key])).ToList(),
            groups.Select(g => new NotesAssessmentGroup(g.Assessment, g.Drafts.Select(d => d.ToEntry(order[d.Key])).ToList())).ToList());
    }

    // An entry being put together from its rows.
    private sealed class Draft(string key, NotesEntryKind kind, TaxonSummary? taxon, ExtraSpeciesRow? extra, string name) {
        private readonly List<NotesWrittenName> _names = [];
        private readonly List<NotesAssessment> _assessments = [];
        private readonly List<string> _sources = [];
        public string Key => key;

        public void Add(NotesWrittenName? written, NotesAssessment assessment, IReadOnlyList<string>? sources) {
            _sources.AddRange((sources ?? []).Where(s => !_sources.Contains(s)));
            if (written is not null && !_names.Exists(n => string.Equals(n.Text, written.Text, StringComparison.Ordinal))) {
                _names.Add(written);
            }
            if (!_assessments.Contains(assessment)) {
                _assessments.Add(assessment);
            }
        }

        public NotesTaxonEntry ToEntry(int order) => new(key, kind, taxon, extra, name, _names, _assessments, order) {
            Sources = _sources.Order(StringComparer.Ordinal).ToList(),
        };
    }

    // Null for a row the page cannot show: its taxon or extra species is not in the database.
    private static NotesEntryKind? KindOf(NotesNameRow row, ExtraSpeciesRow? extra) => row.Match switch {
        "none" => NotesEntryKind.NotFound,
        "subspecies" => row.Taxon is null ? null : NotesEntryKind.Infraspecific,
        _ when row.Taxon is not null => NotesEntryKind.Taxon,
        _ when extra is not null => NotesEntryKind.Extra,
        _ => null,
    };

    // Rows of the same year, or of the same assessment when it has no year, share a group.
    private static bool SameYear(NotesAssessment group, NotesNameRow row) =>
        group.Year is { } year ? row.AssessmentYear == year : row.AssessmentYear is null && row.AssessmentId == group.AssessmentId;

    private static readonly string[] Order = ["EX", "EW", "CR", "EN", "VU", "NT", "LC", "DD"];

    /// EX first, then EW, CR (Possibly Extinct before Possibly Extinct in the Wild before other CR),
    /// EN, VU, NT (with LR/cd and LR/nt), LC (with LR/lc), DD, and anything else last.
    public static int CategoryRank(string? category, bool possiblyExtinct, bool possiblyExtinctInTheWild) {
        var code = category?.Trim() switch {
            "LR/cd" or "LR/nt" => "NT",
            "LR/lc" => "LC",
            var c => c,
        };
        var at = code is null ? -1 : Array.IndexOf(Order, code);
        if (at < 0) {
            return Order.Length * 3;
        }
        var tag = code == "CR" ? (possiblyExtinct ? 0 : possiblyExtinctInTheWild ? 1 : 2) : 0;
        return at * 3 + tag;
    }
}
