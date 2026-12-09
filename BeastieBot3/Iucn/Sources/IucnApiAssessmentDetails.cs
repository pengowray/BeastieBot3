using System.Globalization;
using System.Text.Json;

// Reads a cached /api/v4/assessment/{id} payload into an IucnAssessmentDetail. The fields:
//
//   assessment_id, sis_taxon_id (else taxon.sis_id), year_published, citation
//   taxon.scientific_name, taxon.subpopulation_name
//   scopes[].description.en
//   credits[]: credit_type_name, full, value[]
//   locations[]: code, description.en, origin, presence, is_endemic
//   population_trend.description.en, red_list_category.version
//   supplementary_info.population_size, supplementary_info.generational_length
//   documentation.taxonomic_notes
//
// A string field may also be a JSON number (year_published is either), read as its text, except in
// locations[], where only strings are read.

namespace BeastieBot3.Iucn.Sources;

internal static class IucnApiAssessmentDetails {
    /// The detail of one payload; null when the payload is not a JSON object or has no assessment
    /// id or taxon id.
    public static IucnAssessmentDetail? FromPayload(JsonElement root, DateTime? downloadedAtUtc) {
        if (root.ValueKind != JsonValueKind.Object) return null;
        var taxon = root.TryGetProperty("taxon", out var t) && t.ValueKind == JsonValueKind.Object ? t : (JsonElement?)null;
        var assessmentId = ReadLong(root, "assessment_id");
        var taxonId = ReadLong(root, "sis_taxon_id") ?? (taxon is { } t1 ? ReadLong(t1, "sis_id") : null);
        if (assessmentId is null || taxonId is null) return null;
        return new IucnAssessmentDetail {
            AssessmentId = assessmentId.Value,
            TaxonId = taxonId.Value,
            Source = IucnDetailSource.ApiPayload,
            RetrievedAtUtc = downloadedAtUtc,
            ScientificName = taxon is { } t2 ? ReadString(t2, "scientific_name") : null,
            SubpopulationName = taxon is { } t3 ? ReadString(t3, "subpopulation_name") : null,
            YearPublished = ReadString(root, "year_published"),
            Citation = ReadString(root, "citation"),
            ScopeDescriptions = ScopeDescriptions(root),
            Credits = Credits(root),
            Locations = Locations(root),
            PopulationTrend = Child(root, "population_trend") is { } trend && Child(trend, "description") is { } d
                ? ReadString(d, "en") : null,
            CriteriaVersion = Child(root, "red_list_category") is { } category ? ReadString(category, "version") : null,
            PopulationSize = Child(root, "supplementary_info") is { } info ? ReadString(info, "population_size") : null,
            GenerationLength = Child(root, "supplementary_info") is { } info2 ? ReadString(info2, "generational_length") : null,
            TaxonomicNotes = Child(root, "documentation") is { } documentation ? ReadString(documentation, "taxonomic_notes") : null,
        };
    }

    /// credits[] as credit blocks: a block that is not an object or has no credit_type_name is left
    /// out; Values is null when the block has no value[] array, and lists only its string entries.
    public static IReadOnlyList<IucnCredit> Credits(JsonElement root) {
        if (root.ValueKind != JsonValueKind.Object
            || !root.TryGetProperty("credits", out var credits) || credits.ValueKind != JsonValueKind.Array) {
            return [];
        }
        var list = new List<IucnCredit>();
        foreach (var credit in credits.EnumerateArray()) {
            if (credit.ValueKind != JsonValueKind.Object) continue;
            var type = ReadString(credit, "credit_type_name")?.Trim();
            if (string.IsNullOrEmpty(type)) continue;
            list.Add(new IucnCredit(type, ReadString(credit, "full"), Values(credit)));
        }
        return list;
    }

    /// value[]'s string entries, or null when the block has no value[] array.
    public static IReadOnlyList<string?>? Values(JsonElement credit) {
        if (!credit.TryGetProperty("value", out var value) || value.ValueKind != JsonValueKind.Array) return null;
        var entries = new List<string?>();
        foreach (var entry in value.EnumerateArray()) {
            if (entry.ValueKind == JsonValueKind.String) entries.Add(entry.GetString());
        }
        return entries;
    }

    /// locations[]: only string fields are read.
    public static IReadOnlyList<IucnLocation> Locations(JsonElement root) {
        if (root.ValueKind != JsonValueKind.Object
            || !root.TryGetProperty("locations", out var locations) || locations.ValueKind != JsonValueKind.Array) {
            return [];
        }
        var list = new List<IucnLocation>();
        foreach (var location in locations.EnumerateArray()) {
            if (location.ValueKind != JsonValueKind.Object) continue;
            string? name = null;
            if (location.TryGetProperty("description", out var description) && description.ValueKind == JsonValueKind.Object) {
                name = StringOnly(description, "en");
            }
            list.Add(new IucnLocation(StringOnly(location, "code"), name, StringOnly(location, "origin"), StringOnly(location, "presence"),
                location.TryGetProperty("is_endemic", out var endemic) && endemic.ValueKind == JsonValueKind.True));
        }
        return list;
    }

    // scopes[].description.en: "Global", "Europe", "Gulf of Mexico".
    private static List<string> ScopeDescriptions(JsonElement root) {
        var descriptions = new List<string>();
        if (!root.TryGetProperty("scopes", out var scopes) || scopes.ValueKind != JsonValueKind.Array) return descriptions;
        foreach (var scope in scopes.EnumerateArray()) {
            if (scope.ValueKind == JsonValueKind.Object && Child(scope, "description") is { } description
                && ReadString(description, "en") is { } text && !string.IsNullOrWhiteSpace(text)) {
                descriptions.Add(text.Trim());
            }
        }
        return descriptions;
    }

    private static JsonElement? Child(JsonElement element, string property) =>
        element.TryGetProperty(property, out var child) && child.ValueKind == JsonValueKind.Object ? child : null;

    private static long? ReadLong(JsonElement element, string property) {
        if (!element.TryGetProperty(property, out var value)) return null;
        return value.ValueKind switch {
            JsonValueKind.Number when value.TryGetInt64(out var n) => n,
            JsonValueKind.String when long.TryParse(value.GetString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var n) => n,
            _ => null,
        };
    }

    private static string? ReadString(JsonElement element, string property) {
        if (!element.TryGetProperty(property, out var value)) return null;
        return value.ValueKind switch {
            JsonValueKind.String => value.GetString(),
            JsonValueKind.Number => value.GetRawText(),
            _ => null,
        };
    }

    private static string? StringOnly(JsonElement element, string property) =>
        element.TryGetProperty(property, out var value) && value.ValueKind == JsonValueKind.String ? value.GetString() : null;
}
