using BeastieBot3.Site.Update;

// Whether a page asks this bot not to edit it, as Template:Bots on English Wikipedia describes:
// {{nobots}}, {{bots|deny=all}}, {{bots|deny=Beastie Bot,OtherBot}}, {{bots|allow=none}} and
// {{bots|allow=OtherBot}}. A template inside a comment or <nowiki> does not count.

namespace BeastieBot3.Wikipedia;

internal static class BotExclusion {
    public const string BotName = "Beastie Bot";

    public static bool IsExcluded(WikitextScanner page, string botName = BotName) {
        foreach (var template in page.Templates) {
            if (template.Name == "nobots") {
                return true;
            }
            if (template.Name != "bots") {
                continue;
            }
            if (Names(page, template, "allow") is { } allowed && !Lists(allowed, botName)) {
                return true;
            }
            if (Names(page, template, "deny") is { } denied && Lists(denied, botName)) {
                return true;
            }
        }
        return false;
    }

    // The names in a parameter's comma-separated list; null when the parameter is absent or empty.
    private static List<string>? Names(WikitextScanner page, WikiTemplate template, string parameter) =>
        template.Named(parameter) is { } p && page.CoreText(p.Value) is { Length: > 0 } value
            ? value.Split(',', StringSplitOptions.RemoveEmptyEntries).Select(Key).ToList()
            : null;

    private static bool Lists(List<string> names, string botName) => names.Contains("all") || names.Contains(Key(botName));

    // "Beastie Bot", "Beastie_Bot" and "BeastieBot" are the same bot.
    private static string Key(string name) => string.Concat(name.Where(char.IsLetterOrDigit)).ToLowerInvariant();
}
