using System.Text.RegularExpressions;
using BeastieBot3.Shared.SiteData;
using BeastieBot3.SiteBuild.ExtraSpecies;

// The names of other taxa in the taxonomic notes of a taxon's global assessments, each year's
// (notes_name), for "Named in IUCN's taxonomic notes" on its page. The list shows a reader which
// taxonomy the notes talk about (splits, merges, synonyms, subspecies); what the notes say about each
// name is on IUCN's website, since the notes are narrative text and the site database must not hold
// them. The taxon may be in the release or not: an old id's notes often name the taxa it was split
// into.
//
// SiteNotesNameIndex holds the names the build knows, each with its kingdom and family.
// TaxonomicNotesNames reads the scientific names from the notes, and this finds what each one is, in
// the taxon's kingdom, in this order:
//
//   taxon         the taxon in the release with that scientific name, rank markers ignored
//                 ("Sarotherodon tournieri liberiensis" is "Sarotherodon tournieri ssp. liberiensis");
//   iucn-synonym  the one taxon in the release whose IUCN synonyms have the name ("Cebuella pygmaea
//                 niveiventris" is Cebuella niveiventris);
//   subspecies    a subspecies or variety that another source lists under a species in the release
//                 (infraspecific_name), with that species;
//   extra         a species of the Catalogue of Life that IUCN does not have (extra_species);
//   synonym       the one taxon in the release that the Catalogue of Life, Wikidata, a Wikipedia
//                 taxobox or a checklist gives the name as a synonym of;
//   extra         a species of Wikidata that IUCN and the Catalogue of Life do not have;
//   taxon         the one old IUCN taxon id with that scientific name (a taxon not in the release,
//                 which has a page with its past assessments);
//   none          no source has the name. It is kept when it is all the text of an italic element
//                 and its genus is the taxon's own or a genus of the taxon's family, so
//                 "B. brydei" in the notes of a Balaenoptera is kept and "Sensu stricto" is not. In
//                 plain text it is kept only as the taxon's own genus abbreviated and one epithet
//                 ("B. brydei").
//
// Then the English common names of the taxa and extra species of the taxon's own family are looked
// for in the notes' plain text (match 'common'). The names are IUCN's English names, each taxon's
// main English name on the site, the checklists' names and the extra species' names; the other
// sources' names include too many names of whole groups ("dung beetle"). A name is two words or
// more, or one word of four letters or more that is the main English name of its taxon, is written
// with a capital and is not also a genus ("Galaxias"). The longest name at each place is taken. A
// name written in lower case is often a group ("squirrel monkey", which IUCN also gives as a name of
// one subspecies), so in lower case only a taxon's main English name is read, and no plural
// ("booted eagles"); with a capital, a final "s" or "es" is allowed ("Bryde's Whales"). A name that is
// also the English name of a group of the tree is never read ("Squirrel monkey" is the genus Saimiri).
// A name in GenericCommonNames is never read either ("dung beetle" is IUCN's name for one species
// and no group of the tree has it).
//
// Left out: the taxon's own scientific name and synonyms (a name another source lists both as its
// synonym and as its subspecies is a subspecies) and its own common names; a scientific name of two
// or more taxa in the release; an IUCN synonym of two or more; a common name of two or more species.
// A taxon's own subspecies and its own species are listed like any other name.

namespace BeastieBot3.SiteBuild;

/// One name in one assessment's notes. NameInNotes: as the notes write it ("B. b. borealis",
/// "Bryde's Whales"). Name: the scientific name with its abbreviations expanded, as the source that
/// has it writes it; for a common name, the name as the source writes it. NamedTaxonId: the taxon in
/// the release (for 'subspecies', its species); ExtraId: the extra species.
internal sealed record SiteNotesNameRow(long TaxonId, long AssessmentId, int Position, string NameInNotes, string Name, string NameType,
    string Match, long? NamedTaxonId, int? ExtraId);

internal static class NotesNameMatch {
    public const string Taxon = "taxon";
    public const string IucnSynonym = "iucn-synonym";
    public const string Synonym = "synonym";
    public const string Extra = "extra";
    public const string Subspecies = "subspecies";
    public const string Common = "common";
    public const string None = "none";
}

/// The names the build knows, for reading taxonomic notes. Fill it before the taxa's names are
/// written (which clears their lists), then add the extra species and the other sources' subspecies.
internal sealed partial class SiteNotesNameIndex {
    internal enum Kind { Taxon, IucnSynonym, Subspecies, ColExtra, Synonym, WikidataExtra, OldTaxon }

    /// What a name is: a taxon in the release (for Subspecies, the species) or an extra species.
    /// Written: the name as the source writes it.
    internal sealed record Target(Kind Kind, SiteTaxon? Taxon, ExtraEntry? Extra, string Written, bool IsMain = false) {
        public string? Family => Taxon is not null ? FamilyKey(Taxon.Family) : FamilyKey(Extra!.FamilyNode?.Name);
        public string? Genus => Taxon is not null ? Taxon.Genus : Extra!.Genus;
        public object Identity => Kind == Kind.Subspecies ? (Taxon!.TaxonId, Written) : Taxon is not null ? Taxon.TaxonId : Extra!;
    }

    private readonly Dictionary<(string Kingdom, string Key), List<Target>> _scientific = new();
    private readonly Dictionary<(string Kingdom, string Key), List<Target>> _common = new();
    private readonly Dictionary<long, HashSet<string>> _ownScientific = new();
    private readonly HashSet<(string Kingdom, string Genus)> _allGenera = new();
    private readonly HashSet<string> _groupNames = new(StringComparer.Ordinal);
    private readonly Dictionary<long, HashSet<string>> _ownCommon = new();
    private readonly HashSet<(string Kingdom, string Family, string Genus)> _genera = new();

    public void AddTaxa(IEnumerable<SiteTaxon> taxa) {
        foreach (var taxon in taxa) {
            if (string.IsNullOrWhiteSpace(taxon.Kingdom)) {
                continue;
            }
            var kingdom = KingdomKey(taxon.Kingdom);
            var synonyms = taxon.ColSynonyms.Concat(taxon.WikidataSynonyms).Concat(taxon.WikipediaSynonyms).Select(s => s.Name)
                .Concat(taxon.ChecklistNames.Where(n => n.Type != "common").Select(n => n.Name)).ToList();
            var common = taxon.IucnCommonNames.Where(n => n.Language == "en").Select(n => (n.Name, n.IsMain))
                .Concat(taxon.ChecklistNames.Where(n => n.Type == "common").Select(n => (n.Name, false)))
                .Append((taxon.CommonNameEn ?? string.Empty, true))
                .Where(n => !string.IsNullOrWhiteSpace(n.Item1)).ToList();
            _ownScientific[taxon.TaxonId] = taxon.IucnSynonyms.Select(s => s.Name).Append(taxon.ScientificName)
                .Select(ScientificKey).ToHashSet(StringComparer.Ordinal);
            // Every source's names are the taxon's own, so none of them is read as another taxon's.
            _ownCommon[taxon.TaxonId] = common.Select(n => n.Item1).Concat(taxon.EnglishNames.Select(n => n.Name))
                .Select(CommonKey).ToHashSet(StringComparer.Ordinal);
            if (taxon.Genus is { } own) {
                _allGenera.Add((kingdom, own.ToUpperInvariant()));
            }
            if (!taxon.InRelease) {
                Add(_scientific, kingdom, ScientificKey(taxon.ScientificName), new Target(Kind.OldTaxon, taxon, null, taxon.ScientificName));
                continue;
            }
            Add(_scientific, kingdom, ScientificKey(taxon.ScientificName), new Target(Kind.Taxon, taxon, null, taxon.ScientificName));
            foreach (var synonym in taxon.IucnSynonyms) {
                Add(_scientific, kingdom, ScientificKey(synonym.Name), new Target(Kind.IucnSynonym, taxon, null, synonym.Name));
            }
            foreach (var synonym in synonyms) {
                Add(_scientific, kingdom, ScientificKey(synonym), new Target(Kind.Synonym, taxon, null, synonym));
            }
            foreach (var (name, isMain) in common) {
                Add(_common, kingdom, CommonKey(name), new Target(Kind.Taxon, taxon, null, name, isMain));
            }
            if (taxon.Genus is { } genus && FamilyKey(taxon.Family) is { } family) {
                _genera.Add((kingdom, family, genus.ToUpperInvariant()));
            }
        }
    }

    /// The English names of the groups of the tree ("squirrel monkeys"), which are not read as a species' name.
    public void AddGroups(IEnumerable<SiteTreeNode> nodes) {
        foreach (var name in nodes.Select(n => n.CommonNameEn).OfType<string>()) {
            _groupNames.UnionWith(SiteNotesNames.Keys(name));
        }
    }

    public bool IsGroupName(string key) => _groupNames.Contains(key);

    public void AddExtras(IEnumerable<ExtraEntry> entries) {
        foreach (var entry in entries) {
            var kingdom = KingdomKey(entry.Kingdom);
            var kind = entry.ColId is not null ? Kind.ColExtra : Kind.WikidataExtra;
            Add(_scientific, kingdom, ScientificKey(entry.Name), new Target(kind, null, entry, entry.Name));
            if (entry.WikidataName is { } other) {
                Add(_scientific, kingdom, ScientificKey(other), new Target(kind, null, entry, entry.Name));
            }
            if (entry.CommonNameEn is { } common) {
                Add(_common, kingdom, CommonKey(common), new Target(kind, null, entry, common, IsMain: true));
            }
            _allGenera.Add((kingdom, entry.Genus.ToUpperInvariant()));
            if (FamilyKey(entry.FamilyNode?.Name) is { } family) {
                _genera.Add((kingdom, family, entry.Genus.ToUpperInvariant()));
            }
        }
    }

    /// The other sources' subspecies and varieties of the species in the release (infraspecific_name).
    public void AddSubspecies(IEnumerable<SiteInfraspecificName> rows, IReadOnlyDictionary<long, SiteTaxon> taxa) {
        foreach (var row in rows) {
            if (taxa.TryGetValue(row.TaxonId, out var species) && !string.IsNullOrWhiteSpace(species.Kingdom)) {
                Add(_scientific, KingdomKey(species.Kingdom), ScientificKey(row.Name), new Target(Kind.Subspecies, species, null, row.Name));
            }
        }
    }

    private static void Add(Dictionary<(string, string), List<Target>> index, string kingdom, string key, Target target) {
        if (key.Length == 0) {
            return;
        }
        if (!index.TryGetValue((kingdom, key), out var list)) {
            index[(kingdom, key)] = list = [];
        }
        if (!list.Exists(t => t.Kind == target.Kind && Equals(t.Identity, target.Identity))) {
            list.Add(target);
        } else if (target.IsMain) {
            list[list.FindIndex(t => t.Kind == target.Kind && Equals(t.Identity, target.Identity))] = target;
        }
    }

    public IReadOnlyList<Target> Scientific(string kingdom, string name) =>
        _scientific.TryGetValue((kingdom, ScientificKey(name)), out var list) ? list : [];

    /// key: CommonKey of the words.
    public IReadOnlyList<Target> Common(string kingdom, string key) => _common.TryGetValue((kingdom, key), out var list) ? list : [];

    public bool IsOwnScientific(long taxonId, string name) => _ownScientific.TryGetValue(taxonId, out var keys) && keys.Contains(ScientificKey(name));
    public bool IsOwnCommon(long taxonId, string key) => _ownCommon.TryGetValue(taxonId, out var keys) && keys.Contains(key);
    public bool IsGenus(string kingdom, string word) => _allGenera.Contains((kingdom, word.ToUpperInvariant()));
    public bool IsGenusOfFamily(string kingdom, string? family, string genus) =>
        family is not null && _genera.Contains((kingdom, family, genus.ToUpperInvariant()));

    /// A scientific name folded (SiteNameKey.Fold) with its rank markers removed.
    internal static string ScientificKey(string name) => SiteNameKey.Fold(RankMarker().Replace(name, " "));

    /// A common name folded, with one form of apostrophe.
    internal static string CommonKey(string name) => SiteNameKey.Fold(name.Replace('’', '\'').Replace('‘', '\''));

    internal static string KingdomKey(string kingdom) => kingdom.Trim().ToUpperInvariant();
    internal static string? FamilyKey(string? family) => string.IsNullOrWhiteSpace(family) ? null : family.Trim().ToUpperInvariant();

    [GeneratedRegex(@"\s(?:ssp|subsp|var)\.\s", RegexOptions.IgnoreCase)]
    private static partial Regex RankMarker();
}

internal static partial class SiteNotesNames {
    /// notes: the taxonomic notes (HTML) of each global assessment of each taxon, by taxon id.
    /// One row per name in an assessment's notes.
    public static List<SiteNotesNameRow> Find(IReadOnlyCollection<SiteTaxon> taxa,
        IReadOnlyDictionary<long, List<(long AssessmentId, string NotesHtml)>> notes, SiteNotesNameIndex index, SiteBuildStats stats) {
        var byId = taxa.Where(t => !string.IsNullOrWhiteSpace(t.Kingdom)).ToDictionary(t => t.TaxonId);
        var rows = new List<SiteNotesNameRow>();
        foreach (var (taxonId, assessments) in notes.OrderBy(n => n.Key)) {
            if (!byId.TryGetValue(taxonId, out var taxon)) {
                continue;
            }
            var before = rows.Count;
            foreach (var (assessmentId, html) in assessments.OrderBy(a => a.AssessmentId)) {
                rows.AddRange(Find(taxon, assessmentId, html, index, stats));
            }
            if (rows.Count > before) {
                stats.TaxaWithNotesNames++;
            }
        }
        foreach (var row in rows) {
            stats.Count(stats.NotesNamesByMatch, row.Match);
        }
        return rows;
    }

    /// The rows of one assessment's notes.
    public static List<SiteNotesNameRow> Find(SiteTaxon taxon, long assessmentId, string notesHtml, SiteNotesNameIndex index, SiteBuildStats stats) {
        var kingdom = SiteNotesNameIndex.KingdomKey(taxon.Kingdom!);
        var family = SiteNotesNameIndex.FamilyKey(taxon.Family);
        bool Near(SiteNotesNameIndex.Target target) =>
            (family is not null && target.Family == family)
            || (taxon.Genus is not null && string.Equals(target.Genus, taxon.Genus, StringComparison.OrdinalIgnoreCase));

        var rows = new List<SiteNotesNameRow>();
        var seen = new HashSet<(string, string)>();
        void Add(string written, string name, string type, string match, long? namedTaxonId, int? extraId) {
            if (seen.Add((type, type == SiteNameType.Common ? $"{namedTaxonId}/{extraId}" : SiteNotesNameIndex.ScientificKey(name)))) {
                rows.Add(new SiteNotesNameRow(taxon.TaxonId, assessmentId, rows.Count, written, name, type, match, namedTaxonId, extraId));
            }
        }

        var names = TaxonomicNotesNames.Read(notesHtml, taxon.Genus, taxon.SpeciesEpithet,
            name => index.Scientific(kingdom, name).Count > 0, name => index.Scientific(kingdom, name).Any(Near));
        foreach (var name in names) {
            if (index.IsOwnScientific(taxon.TaxonId, name.Full)) {
                continue;
            }
            var targets = index.Scientific(kingdom, name.Full);
            if (targets.Count == 0) {
                var words = name.Full.Split(' ');
                var ownGenus = string.Equals(words[0], taxon.Genus, StringComparison.OrdinalIgnoreCase);
                if ((name.Sure ? ownGenus || index.IsGenusOfFamily(kingdom, family, words[0])
                        // In plain text "A. corticis-group" and "H. mabouia-mercatorius" are not names.
                        : ownGenus && words.Length == 2 && !words[1].Contains('-'))
                    && !words.Skip(1).Any(NotEpithets.Contains)) {
                    Add(name.Written, name.Full, SiteNameType.Scientific, NotesNameMatch.None, null, null);
                }
                continue;
            }
            // Another source's synonym of the taxon itself is the taxon's own name.
            if (Choose(targets, stats) is not { } target
                || (target.Kind != SiteNotesNameIndex.Kind.Subspecies && target.Taxon?.TaxonId == taxon.TaxonId)) {
                continue;
            }
            var match = target.Kind switch {
                SiteNotesNameIndex.Kind.Taxon or SiteNotesNameIndex.Kind.OldTaxon => NotesNameMatch.Taxon,
                SiteNotesNameIndex.Kind.IucnSynonym => NotesNameMatch.IucnSynonym,
                SiteNotesNameIndex.Kind.Synonym => NotesNameMatch.Synonym,
                SiteNotesNameIndex.Kind.Subspecies => NotesNameMatch.Subspecies,
                _ => NotesNameMatch.Extra,
            };
            Add(name.Written, target.Written, SiteNameType.Scientific, match, target.Taxon?.TaxonId, target.Extra?.ExtraId);
        }

        if (family is not null) {
            var (text, _) = TaxonomicNotesNames.PlainText(notesHtml);
            foreach (var (written, target) in CommonNames(text, taxon, kingdom, family, index, stats)) {
                Add(written, target.Written, SiteNameType.Common, NotesNameMatch.Common, target.Taxon?.TaxonId, target.Extra?.ExtraId);
            }
        }
        return rows;
    }

    // The first kind in the order above that has targets. A scientific name or an IUCN synonym of two
    // or more taxa is left out; for the other kinds, two or more go on to the next kind.
    private static SiteNotesNameIndex.Target? Choose(IReadOnlyList<SiteNotesNameIndex.Target> targets, SiteBuildStats stats) {
        foreach (var group in targets.GroupBy(t => t.Kind).OrderBy(g => g.Key)) {
            var distinct = group.DistinctBy(t => t.Identity).ToList();
            if (distinct.Count == 1) {
                return distinct[0];
            }
            if (group.Key is SiteNotesNameIndex.Kind.Taxon or SiteNotesNameIndex.Kind.IucnSynonym) {
                break;
            }
        }
        stats.NotesNamesOfSeveralTaxa++;
        return null;
    }

    private const int LongestCommonName = 6;

    // The English common names in the text, the longest at each place, each target once.
    internal static List<(string Written, SiteNotesNameIndex.Target Target)> CommonNames(string text, SiteTaxon taxon, string kingdom, string family,
        SiteNotesNameIndex index, SiteBuildStats stats) {
        var found = new List<(string, SiteNotesNameIndex.Target)>();
        var words = Word().Matches(text);
        for (var i = 0; i < words.Count; i++) {
            for (var n = Math.Min(LongestCommonName, words.Count - i); n >= 1; n--) {
                var last = words[i + n - 1];
                var written = text[words[i].Index..(last.Index + last.Length)];
                if (n > 1 && Clause().IsMatch(written)) {
                    continue;
                }
                var taken = false;
                var keys = Keys(written).ToList();
                for (var k = 0; k < keys.Count; k++) {
                    var key = keys[k];
                    if (index.IsOwnCommon(taxon.TaxonId, key)) {
                        taken = true;
                        break;
                    }
                    var targets = index.Common(kingdom, key).Where(t => t.Family == family && t.Taxon?.TaxonId != taxon.TaxonId).ToList();
                    if (n == 1) {
                        targets = written.Length >= 4 && char.IsUpper(written[0]) && !index.IsGenus(kingdom, written)
                            ? targets.Where(t => t.IsMain).ToList() : [];
                    } else if (!char.IsUpper(written[0])) {
                        targets = k > 0 ? [] : targets.Where(t => t.IsMain).ToList();
                    }
                    if (index.IsGroupName(key) || GenericCommonNames.Contains(key)) {
                        targets = [];
                    }
                    if (targets.Count == 0) {
                        continue;
                    }
                    taken = true;
                    // A taxon in the release before an extra species, and a species before its
                    // subspecies and subpopulations, which often share its name.
                    var inRelease = targets.Where(t => t.Taxon is not null).ToList();
                    var species = inRelease.Where(t => t.Taxon!.Kind == SiteTaxonKind.Species).ToList();
                    var choice = species.Count > 0 ? species : inRelease.Count > 0 ? inRelease : targets;
                    if (choice.DistinctBy(t => t.Identity).Count() != 1) {
                        stats.NotesCommonNamesOfSeveralTaxa++;
                    } else if (!found.Exists(f => Equals(f.Item2.Identity, choice[0].Identity))) {
                        found.Add((written, choice[0]));
                    }
                    break;
                }
                if (taken) {
                    i += n - 1;
                    break;
                }
            }
        }
        return found;
    }

    // The keys to look a run of words up by: as written, then without a final "s" or "es".
    internal static IEnumerable<string> Keys(string written) {
        var key = SiteNotesNameIndex.CommonKey(written);
        yield return key;
        if (key.Length > 3 && key.EndsWith('s')) {
            yield return key[..^1];
            if (key.Length > 4 && key.EndsWith("es", StringComparison.Ordinal)) {
                yield return key[..^2];
            }
        }
    }

    // English names that notes use for a kind of animal or plant, though a source gives each as the
    // name of one species ("dung beetle" is IUCN's name for Canthon columbianus, "Vetch" the main
    // name of Vicia hyrcanica). Chosen from the names read most often in a trial build. In the form
    // of CommonKey, singular.
    private static readonly HashSet<string> GenericCommonNames = new(new[] {
        "dung beetle", "bean", "vetch", "apple", "onion", "cassava", "grass", "cotton", "plum", "cherry", "pea", "rice", "wheat", "millet",
        "clover", "trout", "salmon", "whitefish",
    }.Select(SiteNotesNameIndex.CommonKey), StringComparer.Ordinal);

    // Words that follow a genus in italics and are not epithets.
    private static readonly HashSet<string> NotEpithets = new(StringComparer.Ordinal) {
        "sp", "spp", "ssp", "subsp", "var", "cf", "aff", "nr", "nov", "gen", "sensu", "stricto", "lato", "str", "lat", "auct", "non", "nec",
        "pro", "parte", "and", "or", "et", "in", "is", "the", "of", "de", "complex", "group", "species", "subspecies", "form", "forma",
        "contra", "fide", "vide", "pers", "comm", "coast", "type", "holotype", "isotype", "syntype", "lectotype", "neotype", "paratype", "obs", "unpubl", "data", "prep", "litt", "press", "nomen", "incertae", "sedis", "hybrid", "indet", "agg", "sect", "subgen", "vel", "ex", "apud", "auctorum",
    };

    // A word of a common name: letters, with apostrophes, hyphens and full stops inside ("Bryde's",
    // "Red-necked", "St.Helena").
    [GeneratedRegex(@"\p{L}[\p{L}\p{M}]*(?:['’.-][\p{L}\p{M}]+)*")]
    private static partial Regex Word();

    // Punctuation that ends a clause between two words: a common name does not run across it.
    [GeneratedRegex(@"[.,;:()\[\]""“”/] |[(\[""“”/]")]
    private static partial Regex Clause();
}
