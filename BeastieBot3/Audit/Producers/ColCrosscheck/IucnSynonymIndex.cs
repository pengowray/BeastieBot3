using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading;
using Microsoft.Data.Sqlite;
using BeastieBot3.Iucn.Sources;

// Where a Catalogue of Life preferred (accepted) name is already recorded as a synonym on the IUCN
// side. This reads IUCN's synonyms of every taxon once (IucnTaxonNamesSource: the API cache's taxon
// records, and the CSV export for taxa with no record) and maps each bare synonym name to the
// accepted IUCN taxa that list it. The
// synonym report uses it to surface the sharpest disagreement: IUCN accepts name X with Y among its
// synonyms while CoL accepts Y with X as a synonym, i.e. the two catalogues are reversed.

namespace BeastieBot3.Audit.Producers.ColCrosscheck;

internal enum IucnSynonymMatch {
    Unknown,     // no index available (no IUCN synonym data), so the question was not answered
    None,        // the name is not an IUCN synonym
    OtherTaxon,  // an IUCN synonym, but of a different taxon
    SameTaxon,   // an IUCN synonym of this same taxon (direction reversed relative to CoL)
}

internal sealed class IucnSynonymIndex {
    private readonly Dictionary<string, HashSet<long>> _byName;
    private readonly Dictionary<long, List<string>> _byTaxon;
    private readonly Dictionary<long, string> _taxonNames;

    public int SynonymNameCount => _byName.Count;

    private IucnSynonymIndex(Dictionary<string, HashSet<long>> byName, Dictionary<long, List<string>> byTaxon,
        Dictionary<long, string>? taxonNames = null) {
        _byName = byName;
        _byTaxon = byTaxon;
        _taxonNames = taxonNames ?? new Dictionary<long, string>();
    }

    // The taxon's own synonyms, as IUCN records them. Read the other way round from Lookup: used to
    // ask whether a taxon whose accepted name is missing from CoL is nevertheless in CoL under one of
    // the names IUCN files as a synonym.
    public IReadOnlyList<string> SynonymsOf(long taxonId) =>
        _byTaxon.TryGetValue(taxonId, out var names) ? names : Array.Empty<string>();

    // Does the CoL accepted name appear among IUCN's synonyms, and if so is it a synonym of this same
    // IUCN taxon (the reversed-direction case) or of a different one?
    public IucnSynonymMatch Lookup(string? colAcceptedName, long iucnTaxonId) {
        var key = Normalize(colAcceptedName);
        if (key.Length == 0 || !_byName.TryGetValue(key, out var taxa)) {
            return IucnSynonymMatch.None;
        }
        return taxa.Contains(iucnTaxonId) ? IucnSynonymMatch.SameTaxon : IucnSynonymMatch.OtherTaxon;
    }

    // The IUCN accepted names the given name is filed under as a synonym, for showing to the reader.
    // A taxon whose accepted name the source did not give is shown by its id.
    public IReadOnlyList<string> AcceptedNamesFor(string? synonymName) {
        var key = Normalize(synonymName);
        if (key.Length == 0 || !_byName.TryGetValue(key, out var taxa)) {
            return Array.Empty<string>();
        }
        return taxa.OrderBy(id => id)
            .Select(id => _taxonNames.TryGetValue(id, out var n) ? n : $"IUCN taxon {id}")
            .ToList();
    }

    // Test seam: build directly from (synonym name, accepted taxon id) pairs.
    public static IucnSynonymIndex FromEntries(IEnumerable<(string Name, long TaxonId)> entries) {
        var map = new Dictionary<string, HashSet<long>>(StringComparer.Ordinal);
        var byTaxon = new Dictionary<long, List<string>>();
        foreach (var (name, taxonId) in entries) {
            Add(map, byTaxon, name, taxonId);
        }
        return new IucnSynonymIndex(map, byTaxon);
    }

    public static IucnSynonymIndex Build(IucnTaxonNamesSource source, int? limit, CancellationToken ct) {
        var map = new Dictionary<string, HashSet<long>>(StringComparer.Ordinal);
        var byTaxon = new Dictionary<long, List<string>>();
        var names = new Dictionary<long, string>();
        var taxa = source.ReadAll(ct);
        if (limit is > 0) {
            taxa = taxa.Take(limit.Value);
        }
        foreach (var taxon in taxa) {
            ct.ThrowIfCancellationRequested();
            if (Trimmed(taxon.ScientificName) is { } accepted) {
                names[taxon.TaxonId] = accepted;
            }
            foreach (var synonym in taxon.Synonyms) {
                if (BareName(synonym) is { } bare) {
                    Add(map, byTaxon, bare, taxon.TaxonId);
                }
            }
        }
        return new IucnSynonymIndex(map, byTaxon, names);
    }

    private static void Add(Dictionary<string, HashSet<long>> map, Dictionary<long, List<string>> byTaxon,
        string name, long taxonId) {
        var key = Normalize(name);
        if (key.Length == 0) {
            return;
        }
        if (!map.TryGetValue(key, out var set)) {
            set = new HashSet<long>();
            map[key] = set;
        }
        set.Add(taxonId);

        // The reverse map keeps the name as written, not the normalised key, because it is looked up
        // in CoL and shown to the reader.
        if (!byTaxon.TryGetValue(taxonId, out var names)) {
            names = new List<string>();
            byTaxon[taxonId] = names;
        }
        var trimmed = name.Trim();
        if (!names.Contains(trimmed, StringComparer.OrdinalIgnoreCase)) {
            names.Add(trimmed);
        }
    }

    // Reconstruct the bare binomial/trinomial from the structured fields (which exclude authorship),
    // so it lines up with CoL's author-free scientificName.
    private static string? BareName(IucnSynonymEntry synonym) {
        var genus = Trimmed(synonym.Genus);
        var species = Trimmed(synonym.Species);
        if (genus is null || species is null) {
            return null;
        }
        var infra = Trimmed(synonym.InfraName);
        return infra is null ? $"{genus} {species}" : $"{genus} {species} {infra}";
    }

    private static string? Trimmed(string? value) => string.IsNullOrWhiteSpace(value) ? null : value.Trim();

    private static string Normalize(string? value) {
        if (string.IsNullOrWhiteSpace(value)) {
            return string.Empty;
        }
        var sb = new StringBuilder(value.Length);
        var previousSpace = false;
        foreach (var ch in value.Trim()) {
            if (char.IsWhiteSpace(ch)) {
                if (!previousSpace) {
                    sb.Append(' ');
                    previousSpace = true;
                }
            } else {
                sb.Append(char.ToLowerInvariant(ch));
                previousSpace = false;
            }
        }
        return sb.ToString();
    }
}
