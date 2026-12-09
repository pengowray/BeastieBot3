using System.Net;
using System.Text.RegularExpressions;

// Names as text, shared by `site build-db` and the readers of IucnTaxonNames (the common names store):
// a name with its HTML tags and stray whitespace removed, and an IUCN synonym's name and authority
// from either source's IucnSynonymEntry.

namespace BeastieBot3.Iucn.Sources;

internal static class IucnNameText {
    private static readonly Regex HtmlTag = new(@"<[^>]*>", RegexOptions.CultureInvariant | RegexOptions.Compiled);
    private static readonly Regex Whitespace = new(@"\s+", RegexOptions.CultureInvariant | RegexOptions.Compiled);

    /// A name as text: HTML tags removed, entities decoded, runs of whitespace collapsed, and the
    /// stray leading backslashes some Catalogue of Life names carry ("\\ Woolly Akodont") removed.
    /// Empty when nothing is left.
    public static string CleanName(string? text) {
        if (string.IsNullOrEmpty(text)) {
            return string.Empty;
        }
        var decoded = WebUtility.HtmlDecode(HtmlTag.Replace(text, " "));
        return CollapseWhitespace(decoded.TrimStart('\\', ' ', '\t'));
    }

    public static string CollapseWhitespace(string text) => Whitespace.Replace(text, " ").Trim();

    /// The synonym without its authority: built from its parts ("Thalarctos maritimus" from the
    /// genus and species; "Felis pardus ssp. orientalis" with the rank marker the full name uses,
    /// else the usual one for the infra type), and from the full name only when the parts are
    /// missing. Notes such as "[nomen nudum]" are left out. Null when there is no name.
    public static string? SynonymName(IucnSynonymEntry entry) =>
        SynonymName(entry.Genus, entry.Species, entry.InfraType, entry.InfraName, entry.SubpopulationName, entry.FullName);

    public static string? SynonymName(string? genus, string? species, string? infraType, string? infraName,
        string? subpopulationName, string? fullName) {
        var g = CleanName(genus);
        var s = CleanName(species);
        if (g.Length == 0 || s.Length == 0) {
            var whole = CleanName(fullName);
            var bracket = whole.IndexOf(" [", StringComparison.Ordinal);
            if (bracket > 0) {
                whole = whole[..bracket].Trim();
            }
            return whole.Length == 0 ? null : whole;
        }

        var name = g + " " + s;
        var infra = CleanName(infraName);
        if (infra.Length > 0) {
            var marker = MarkerBefore(CleanName(fullName), infra) ?? DefaultMarker(infraType);
            name += marker is null ? " " + infra : $" {marker} {infra}";
        }
        var subpopulation = CleanName(subpopulationName).Trim('(', ')', ' ');
        if (subpopulation.Length > 0) {
            name += " " + subpopulation;
        }
        return name;
    }

    /// The authority of the synonym whose name is given: the infraspecific author for an
    /// infraspecific name, else the species author; when the source has neither, the text after the
    /// name in its full name ("Semper, 1874" from "Edodonta constricta Semper, 1874"), without a note
    /// in square brackets.
    public static string? SynonymAuthority(string name, IucnSynonymEntry entry) =>
        SynonymAuthority(name, entry.FullName, entry.SpeciesAuthor, entry.InfraAuthor, !string.IsNullOrWhiteSpace(entry.InfraName));

    public static string? SynonymAuthority(string name, string? fullName, string? speciesAuthor, string? infraAuthor, bool isInfra) {
        var stated = NullIfBlank(CleanName(isInfra ? infraAuthor : speciesAuthor));
        if (stated is not null) {
            return stated;
        }
        var whole = CleanName(fullName);
        var bracket = whole.IndexOf('[', StringComparison.Ordinal);
        if (bracket >= 0) {
            whole = whole[..bracket].Trim();
        }
        return whole.Length > name.Length && whole.StartsWith(name + " ", StringComparison.Ordinal)
            ? NullIfBlank(whole[name.Length..])
            : null;
    }

    private static readonly string[] SynonymMarkers = { "ssp.", "subsp.", "var.", "subvar.", "f.", "forma", "fo." };

    private static string? MarkerBefore(string fullName, string infraName) {
        var words = fullName.Split(' ', StringSplitOptions.RemoveEmptyEntries);
        for (var i = 1; i < words.Length; i++) {
            if (string.Equals(words[i], infraName, StringComparison.Ordinal)
                && SynonymMarkers.Contains(words[i - 1], StringComparer.Ordinal)) {
                return words[i - 1];
            }
        }
        return null;
    }

    private static string? DefaultMarker(string? infraType) => infraType?.Trim().ToLowerInvariant() switch {
        "subspecies" => "ssp.",
        "subspecies (plantae)" => "subsp.",
        "variety" => "var.",
        "forma" => "f.",
        _ => null,
    };

    private static string? NullIfBlank(string? text) => string.IsNullOrWhiteSpace(text) ? null : text.Trim();
}
