// What one Red List assessment says beyond its category, read from either source of IUCN data:
//
//   ApiPayload  the cached /api/v4/assessment/{id} payload (iucn_api_cache.sqlite, table assessments),
//               read by IucnApiAssessmentDetails.
//   CsvExport   the Red List website's CSV export, from the export_ tables `iucn import` writes since
//               2026-2 (export_credits, export_countries, export_dois, export_all_other_fields) and the
//               assessments and taxonomy tables, read by IucnExportAssessmentDetails.
//
// Consumers read this record and never the payload or the tables, so they work with either source.
// IucnAssessmentDetailSource chooses the source for each assessment.
//
// Differences between the sources:
//   - Citation is the API's citation text; the export has none, so for an export record the title
//     annotations ("(amended version of 2019 assessment)", "(errata version published in 2024)") are
//     unknown. Doi is the export's DOI list; the API has the DOI only inside Citation.
//   - The export holds only each taxon's current assessments, with the taxonomic notes of the taxon
//     (taxonomy.taxonomicNotes), which are those of its current assessment. The 2026-2 export left
//     that column empty for every taxon (2026-1 had notes for 50,271), so an export whose column is
//     empty throughout gives TaxonomicNotesKnown false.
//   - The export's countries have no endemic flag; IsEndemic is false in an export record.
//   - Narrative text (rationale, habitat, threats, use and trade) and coded threats and habitats are
//     left out: the site database must not hold them.

namespace BeastieBot3.Iucn.Sources;

internal enum IucnDetailSource {
    ApiPayload,
    CsvExport,
}

/// One credits block. Type is in the API's words: "assessor", "evaluator", "contributor",
/// "facilitators", "institutions" (IucnCreditTypes maps the export's "RedListAssessors" and others).
/// Full is IUCN's display string ("Hoffmann, M. & Sillero-Zubiri, C."); Values the entries of
/// value[] as IUCN wrote them, usually a full name with an affiliation, or null when the block has no
/// value[] (the splitter then has no count of names).
internal sealed record IucnCredit(string Type, string? Full, IReadOnlyList<string?>? Values);

/// One country or area of the assessment's range. Code is IUCN's ("AU", "AU-NSW"), Name its English
/// name, Origin and Presence IUCN's words ("Native", "Extant").
internal sealed record IucnLocation(string? Code, string? Name, string? Origin, string? Presence, bool IsEndemic);

internal sealed record IucnAssessmentDetail {
    public required long AssessmentId { get; init; }
    public required long TaxonId { get; init; }
    public required IucnDetailSource Source { get; init; }

    /// When the payload was downloaded, or when the export zip was imported (UTC).
    public DateTime? RetrievedAtUtc { get; init; }

    /// The taxon name as IUCN's citation title gives it ("Panthera pardus ssp. orientalis",
    /// "Panthera leo West Africa subpopulation").
    public string? ScientificName { get; init; }

    /// The subpopulation name as IUCN writes it ("West Africa subpopulation"); null for species and
    /// infraspecific taxa.
    public string? SubpopulationName { get; init; }

    /// year_published as text ("2026"); null for an unpublished draft.
    public string? YearPublished { get; init; }

    /// IUCN's citation text, with its "Accessed on" sentence; API only.
    public string? Citation { get; init; }

    /// The DOI as the export lists it ("https://dx.doi.org/10.83278/IUCN.UK.2026-2.RLTS.T3755A302397385").
    /// IucnAssessmentDetailSource adds it to an API detail too, from the export.
    public string? Doi { get; init; }

    /// The English names of the scopes ("Global", "Europe").
    public IReadOnlyList<string> ScopeDescriptions { get; init; } = [];

    public IReadOnlyList<IucnCredit> Credits { get; init; } = [];
    public IReadOnlyList<IucnLocation> Locations { get; init; } = [];

    /// population_trend in words ("Decreasing").
    public string? PopulationTrend { get; init; }
    /// The Red List criteria version as IUCN writes it ("3.1").
    public string? CriteriaVersion { get; init; }
    /// supplementary_info.population_size ("1000-1200"), or the export's PopulationSize.range.
    public string? PopulationSize { get; init; }
    /// supplementary_info.generational_length, or the export's GenerationLength.range.
    public string? GenerationLength { get; init; }

    /// The taxonomic notes, as HTML. Read only to find whether there are any and which names they
    /// mention; never stored.
    public string? TaxonomicNotes { get; init; }

    /// False when the source does not say whether there are taxonomic notes.
    public bool TaxonomicNotesKnown { get; init; } = true;
}
