using System.Net;
using System.Text;
using System.Text.RegularExpressions;

// The scientific names in an assessment's taxonomic notes (documentation.taxonomic_notes, HTML),
// for "Named in IUCN's taxonomic notes" on the site (notes_name). Only the names are read; the notes
// are narrative text, which the site database must not hold. No language model reads the notes, so
// some names are missed and a few words that are not names are read as names.
//
// IUCN usually writes names in italics (<i> or <em>), and about 3 in 10 notes have no italics at all.
// The notes are read once from start to end, and a name is one of:
//
//   - A whole name: "Cebuella pygmaea", "Callithrix (Cebuella) pygmaea", "Cebuella pygmaea
//     niveiventris", "Panthera pardus ssp. orientalis".
//   - A name with its genus abbreviated ("C. pygmaea"), which takes the genus of the latest whole
//     name with that initial, and a trinomial with the species abbreviated too ("C. p.
//     niveiventris"), which takes the latest whole species of that genus with that initial, or else
//     the latest one seen abbreviated ("O. a. nitida" after "O. alpina"). Before the first whole
//     name, the taxon's own genus and species are the latest. When no source knows the name with
//     the latest genus and species, the earlier ones with those initials are tried, latest first.
//   - A lone epithet in italics ("brydei"), only when a source knows it as a species of the taxon's
//     own genus or as a subspecies or variety of the taxon's own species.
//
// A name that is all the text of one <i> or <em> element is kept whether or not a source knows it
// (Sure). Any other name, in plain text, as part of a longer run of italics ("B. edeni or B. brydei"
// in one element) or split over two elements, is kept only when `isNear` knows it: "Data are" and
// "Pan is" have the form of a name too. Without isKnown and isNear, only the names that are all of
// an element are read.
//
// A lone genus and anything else in italics ("et al.", "sensu stricto") is not a name, although
// "Sensu stricto" has the form of one: SiteNotesNames leaves out a Sure name no source knows unless
// its genus is the taxon's own or one of its family's.

namespace BeastieBot3.SiteBuild;

/// One name in the notes: Written as the notes write it ("C. p. niveiventris"), Full with the
/// abbreviations expanded ("Cebuella pygmaea niveiventris"). Sure: it is all the text of an italic
/// element.
internal sealed record NotesName(string Written, string Full, bool Sure = true) {
    public bool IsAbbreviated => !string.Equals(Written, Full, StringComparison.Ordinal);
}

internal static partial class TaxonomicNotesNames {
    /// The names in the notes in the order of their first mention, each once (by Full; a written-out
    /// mention is kept in place of an abbreviated one). ownGenus and ownSpecies: the assessed taxon's.
    /// isKnown: whether a source has this name (whole, no abbreviations); isNear: whether a source
    /// has it for a taxon near the assessed taxon. Null: no source is asked.
    public static IReadOnlyList<NotesName> Read(string? notesHtml, string? ownGenus, string? ownSpecies,
        Func<string, bool>? isKnown = null, Func<string, bool>? isNear = null) {
        var found = new List<NotesName>();
        if (string.IsNullOrWhiteSpace(notesHtml)) {
            return found;
        }
        var (text, italic) = PlainText(notesHtml);
        var memory = new Memory();
        var genus = IsGenus(ownGenus) ? ownGenus : null;
        var species = IsEpithet(ownSpecies) ? ownSpecies : null;
        if (genus is not null) {
            memory.Remember(genus, species);
        }

        var index = new Dictionary<string, int>(StringComparer.Ordinal);
        void Add(NotesName name) {
            // An expanded abbreviation counts too, after the species written whole: "O. a. nitida"
            // after "O. alpina" is Ochotona alpina nitida.
            var words = name.Full.Split(' ');
            memory.Remember(words[0], words.Length > 1 ? words[1] : null, whole: !name.IsAbbreviated);
            if (index.TryGetValue(name.Full, out var at)) {
                if (found[at].IsAbbreviated && !name.IsAbbreviated) {
                    found[at] = name;
                }
                return;
            }
            index[name.Full] = found.Count;
            found.Add(name);
        }

        var from = 0;
        while (from < text.Length) {
            var match = Candidate().Match(text, from);
            if (!match.Success) {
                break;
            }
            var read = match.Groups["genus"].Success ? ReadWhole(match, text, italic, isNear)
                : match.Groups["g"].Success ? ReadAbbreviated(match, text, italic, memory, genus, isKnown, isNear)
                : ReadEpithet(match, italic, genus, species, isKnown);
            if (read is { } name) {
                Add(name.Name);
                from = name.End;
            } else {
                // Past the first word only, so that "Formerly Cebuella pygmaea" still finds the name.
                var space = text.IndexOf(' ', match.Index, match.Length);
                from = space < 0 ? match.Index + match.Length : space + 1;
            }
        }
        return found;
    }

    // "Genus species", "Genus (Subgenus) species", "Genus species infra", "Genus species ssp. infra".
    // The subgenus in brackets is left out of the name to look up.
    private static (NotesName Name, int End)? ReadWhole(Match match, string text, int[] italic, Func<string, bool>? isNear) {
        var binomial = $"{match.Groups["genus"].Value} {match.Groups["species"].Value}";
        var options = new List<(IReadOnlyList<string> Fulls, int End)>();
        if (match.Groups["infra"].Success) {
            var marker = match.Groups["marker"].Success ? $" {match.Groups["marker"].Value}" : string.Empty;
            options.Add(([$"{binomial}{marker} {match.Groups["infra"].Value}"], match.Index + match.Length));
        }
        options.Add(([binomial], match.Groups["species"].Index + match.Groups["species"].Length));
        return Choose(match.Index, options, text, italic, null, isNear);
    }

    // "G. species", "G. species infra", "G. s. infra" (the genus, and the species, abbreviated).
    private static (NotesName Name, int End)? ReadAbbreviated(Match match, string text, int[] italic, Memory memory,
        string? ownGenus, Func<string, bool>? isKnown, Func<string, bool>? isNear) {
        var genera = memory.Genera(match.Groups["g"].Value[0]);
        if (genera.Count == 0) {
            return null;
        }
        var first = match.Groups["e1"].Value;
        var firstEnd = match.Groups["e1"].Index + first.Length;
        var options = new List<(IReadOnlyList<string> Fulls, int End)>();
        if (match.Groups["s"].Success) {
            // "C. p. niveiventris": the species of the genus with that initial, the latest first.
            var fulls = genera.SelectMany(g => memory.Species(g, match.Groups["s"].Value[0]).Select(epithet => $"{g} {epithet} {first}")).ToList();
            if (fulls.Count == 0) {
                return null;
            }
            options.Add((fulls, firstEnd));
        } else {
            if (match.Groups["e2"].Success) {
                options.Add((genera.Select(g => $"{g} {first} {match.Groups["e2"].Value}").ToList(), match.Index + match.Length));
            }
            options.Add((genera.Select(g => $"{g} {first}").ToList(), firstEnd));
        }
        if (Choose(match.Index, options, text, italic, isKnown, isNear) is { } chosen) {
            return chosen;
        }
        // "B. brydei" in plain text in the notes of a Balaenoptera is read as a name of the taxon's own
        // genus when no source has it. Only when the taxon's genus is the latest genus with that
        // initial, and the epithet has 4 letters or more ("B. sp." is not a name).
        if (!match.Groups["s"].Success && ownGenus is not null && first.Length >= 4
            && string.Equals(genera[0], ownGenus, StringComparison.Ordinal)) {
            return (new NotesName(text[match.Index..firstEnd], $"{ownGenus} {first}", Sure: false), firstEnd);
        }
        return null;
    }

    // A lone epithet that is all of an italic element, when a source knows it in the taxon's own
    // genus or species. The taxon's own epithet is not read: it would only name the taxon.
    private static (NotesName Name, int End)? ReadEpithet(Match match, int[] italic, string? ownGenus, string? ownSpecies, Func<string, bool>? isKnown) {
        var end = match.Index + match.Length;
        var epithet = match.Groups["lone"].Value;
        if (isKnown is null || ownGenus is null || !IsWholeElement(italic, match.Index, end) || string.Equals(epithet, ownSpecies, StringComparison.Ordinal)) {
            return null;
        }
        var asSpecies = $"{ownGenus} {epithet}";
        if (isKnown(asSpecies)) {
            return (new NotesName(epithet, asSpecies), end);
        }
        var asInfra = ownSpecies is null ? null : $"{ownGenus} {ownSpecies} {epithet}";
        return asInfra is not null && isKnown(asInfra) ? (new NotesName(epithet, asInfra), end) : null;
    }

    // The longest reading first. A reading that is all of an italic element is taken: with the first
    // expansion a source knows, else with the first expansion. Any other reading is taken only with
    // an expansion that isNear knows.
    private static (NotesName Name, int End)? Choose(int start, IReadOnlyList<(IReadOnlyList<string> Fulls, int End)> options,
        string text, int[] italic, Func<string, bool>? isKnown, Func<string, bool>? isNear) {
        foreach (var (fulls, end) in options) {
            var written = text[start..end];
            if (IsWholeElement(italic, start, end)) {
                return (new NotesName(written, (isKnown is null ? null : fulls.FirstOrDefault(isKnown)) ?? fulls[0]), end);
            }
            if (isNear is not null && fulls.FirstOrDefault(isNear) is { } near) {
                return (new NotesName(written, near, Sure: false), end);
            }
        }
        return null;
    }

    // True when the characters from start to end are all the text of one italic element: they are all
    // in it, and the rest of it is only spaces and the punctuation italics often take in
    // (italic[i] < 0 for those).
    private static bool IsWholeElement(int[] italic, int start, int end) {
        var element = Math.Abs(italic[start]);
        if (element == 0) {
            return false;
        }
        for (var i = start; i < end; i++) {
            if (Math.Abs(italic[i]) != element) {
                return false;
            }
        }
        for (var i = start - 1; i >= 0 && Math.Abs(italic[i]) == element; i--) {
            if (italic[i] > 0) {
                return false;
            }
        }
        for (var i = end; i < italic.Length && Math.Abs(italic[i]) == element; i++) {
            if (italic[i] > 0) {
                return false;
            }
        }
        return true;
    }

    private static bool IsEdge(char c) => c is ' ' or '.' or ',' or ';' or ':' or '(' or ')' or '[' or ']' or '"' or '\'' or '“' or '”' or '‘' or '’';

    /// The notes as plain text: tags removed, entities decoded, no-break spaces as spaces and runs of
    /// spaces as one. Italic[i]: 0 when Text[i] is not in italics, else the number of the outermost
    /// <i> or <em> element it is in (from 1), negative for a space or for punctuation that italics
    /// often take in at either end of a name.
    internal static (string Text, int[] Italic) PlainText(string html) {
        var text = new StringBuilder(html.Length);
        var italic = new List<int>(html.Length);
        var depth = 0;
        var element = 0;
        void Append(string piece) {
            foreach (var raw in WebUtility.HtmlDecode(piece)) {
                var c = char.IsWhiteSpace(raw) ? ' ' : raw;
                if (c == ' ' && (text.Length == 0 || text[^1] == ' ')) {
                    continue;
                }
                text.Append(c);
                italic.Add(depth == 0 ? 0 : IsEdge(c) ? -element : element);
            }
        }
        var at = 0;
        foreach (Match tag in Tag().Matches(html)) {
            Append(html[at..tag.Index]);
            at = tag.Index + tag.Length;
            var name = tag.Groups["name"].Value;
            if (name.Equals("i", StringComparison.OrdinalIgnoreCase) || name.Equals("em", StringComparison.OrdinalIgnoreCase)) {
                if (tag.Groups["close"].Success) {
                    depth = Math.Max(0, depth - 1);
                } else if (depth++ == 0) {
                    element++;
                }
            } else if (BlockTag().IsMatch(name)) {
                // A paragraph or a line break: a name never runs across one.
                Append(" ");
            }
        }
        Append(html[at..]);
        return (text.ToString(), italic.ToArray());
    }

    // The genera seen for each initial, latest first, and the species seen for each genus and
    // initial: those written whole, latest first, then those only seen abbreviated ("B. brydei").
    private sealed class Memory {
        private readonly Dictionary<char, List<string>> _genera = new();
        private readonly Dictionary<(string Genus, char Initial), (List<string> Whole, List<string> Abbreviated)> _species = new();

        public void Remember(string genus, string? epithet, bool whole = true) {
            if (!_genera.TryGetValue(genus[0], out var list)) {
                _genera[genus[0]] = list = [];
            }
            if (whole || !list.Contains(genus)) {
                list.Remove(genus);
                list.Insert(0, genus);
            }
            if (epithet is null) {
                return;
            }
            if (!_species.TryGetValue((genus, epithet[0]), out var species)) {
                _species[(genus, epithet[0])] = species = ([], []);
            }
            if (whole || !species.Whole.Contains(epithet)) {
                species.Whole.Remove(epithet);
                species.Abbreviated.Remove(epithet);
                (whole ? species.Whole : species.Abbreviated).Insert(0, epithet);
            }
        }

        public IReadOnlyList<string> Genera(char initial) => _genera.TryGetValue(initial, out var list) ? list.ToList() : [];
        public IReadOnlyList<string> Species(string genus, char initial) =>
            _species.TryGetValue((genus, initial), out var species) ? [.. species.Whole, .. species.Abbreviated] : [];
    }

    private static bool IsGenus(string? word) => word is { Length: > 1 } && GenusWord().IsMatch(word);
    private static bool IsEpithet(string? word) => word is { Length: > 1 } && EpithetWord().IsMatch(word);

    [GeneratedRegex(@"<(?<close>/)?(?<name>[A-Za-z][A-Za-z0-9]*)\b[^>]*>")]
    private static partial Regex Tag();

    [GeneratedRegex(@"^(?:p|br|div|li|ul|ol|td|tr|table|h[1-6])$", RegexOptions.IgnoreCase)]
    private static partial Regex BlockTag();

    [GeneratedRegex(@"^[A-Z][a-z]+$")]
    private static partial Regex GenusWord();

    [GeneratedRegex(@"^[a-z][a-z-]+$")]
    private static partial Regex EpithetWord();

    // A whole name (genus, species, infra), an abbreviated name (g, s, e1, e2) or a lone lower-case
    // word (lone), none of them part of a longer word.
    [GeneratedRegex(@"(?<![\p{L}\p{N}-])(?:"
        + @"(?<genus>[A-Z][a-z]+)(?: \([A-Z][a-z]+\))? (?<species>[a-z][a-z-]+)(?: (?:(?<marker>ssp\.|subsp\.|var\.) )?(?<infra>[a-z][a-z-]+))?"
        + @"|(?<g>[A-Z])\. ?(?:(?<s>[a-z])\. ?)?(?<e1>[a-z][a-z-]+)(?: (?<e2>[a-z][a-z-]+))?"
        + @"|(?<lone>[a-z][a-z-]{2,})"
        + @")(?![\p{L}\p{N}-])")]
    private static partial Regex Candidate();
}
