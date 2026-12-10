namespace BeastieBot3.Web.Flows;

// Hand-maintained catalogue of "flows" — vertical pipelines that walk users
// from inputs through processing steps to outputs. Flows (in display order):
//
//   iucn-import  — get the IUCN dataset in (CSV release vs API), the prerequisite
//                  for everything else; grouped into CSV / API / Compare routes.
//   col-update   — bring in a new Catalogue of Life release and refresh everything
//                  downstream that reads it (a step-by-step guide for non-experts).
//   wiki-reports — the full Wikipedia list/chart generation pipeline.
//   sprat-australia — the Australian threatened-species lists from SPRAT.
//   wikidata-iucn-status — the dry run of IUCN status edits on Wikidata.
//   public-site  — build the public species site's database and deploy it.
//   wiki-quality — coverage and freshness reports on Wikipedia/Wikidata caches.
//   iucn-quality — consistency and cleanup reports on the IUCN dataset.
//
// Each step references data source IDs from `DataSourceCatalogue` (so the
// flow UI can re-use the existing status pills) and command paths from
// `CommandRegistry` (so it can fire jobs through the existing runner).

public sealed record FlowDefinition {
    public required string Id { get; init; }
    public required string Title { get; init; }
    public required string Description { get; init; }
    public IReadOnlyList<FlowStep> Steps { get; init; } = Array.Empty<FlowStep>();
    public IReadOnlyList<FlowResource> Templates { get; init; } = Array.Empty<FlowResource>();
    public IReadOnlyList<FlowResource> Outputs { get; init; } = Array.Empty<FlowResource>();
}

public enum FlowSection {
    Pipeline,     // core path through the flow; rendered as a vertical timeline
    StepByStep,   // the same work as a one-button pipeline step, one command at a time; collapsed panel
    Maintenance,  // repair/coverage steps not normally needed; rendered in a separate panel
}

public sealed record FlowStep {
    public required string Id { get; init; }
    public required string Title { get; init; }
    public required string Description { get; init; }
    public IReadOnlyList<string> Commands { get; init; } = Array.Empty<string>();
    public IReadOnlyList<string> InputSourceIds { get; init; } = Array.Empty<string>();
    public IReadOnlyList<string> OutputSourceIds { get; init; } = Array.Empty<string>();
    public bool Optional { get; init; } = false;
    public string? Note { get; init; }
    public FlowSection Section { get; init; } = FlowSection.Pipeline;

    // Optional numbered walkthrough for steps the user performs by hand (downloading a
    // release, editing config). Rendered collapsed under GuideTitle so the long procedure
    // doesn't crowd the timeline. Plain text, one instruction per entry.
    public string? GuideTitle { get; init; }
    public IReadOnlyList<string> GuideSteps { get; init; } = Array.Empty<string>();

    // Optional on-disk state check (a FlowStepProbes key). Without one, a step can only report
    // when its command last ran — or, with no command at all, nothing. A probe answers whether
    // the step's result is actually in place right now: the release downloaded, imported, and
    // being the one everything reads. See FlowStepProbes.
    public string? Probe { get; init; }

    // Optional sub-section heading within the pipeline. Consecutive steps sharing a Group are
    // rendered under one header (e.g. "1 · From the CSV release"), letting a single flow present
    // several clearly-separated routes. Null = no heading (the default flat timeline).
    public string? Group { get; init; }

    // Glob patterns (under a named safe root) that match the step's output
    // files. The evaluator picks the most-recent matching file per pattern
    // and surfaces it in the snapshot so the UI can link "View latest" per
    // step. Empty = no specific output file (the step writes only to the
    // sqlite stores referenced by OutputSourceIds).
    public IReadOnlyList<FlowOutputPattern> OutputPatterns { get; init; } = Array.Empty<FlowOutputPattern>();
}

public sealed record FlowOutputPattern {
    public required string Root { get; init; }       // "reports" | "wikipedia-output"
    public required string Pattern { get; init; }    // e.g. "iucn-name-changes-*.md"
    public string? Label { get; init; }              // optional human label; defaults to pattern
}

// A file or directory the flow points users at — templates the commands
// consume, or outputs they produce. Keyed by short root id to keep paths
// out of the API surface.
public sealed record FlowResource {
    public required string Label { get; init; }
    public required string Root { get; init; }     // "rules" | "reports" | "wikipedia-output"
    public required string Path { get; init; }     // path under root
    public required string Kind { get; init; }     // "template" | "yaml" | "markdown" | "wikitext" | "directory"
    public string? Description { get; init; }
}

public static class FlowCatalogue {
    public static readonly IReadOnlyList<FlowDefinition> All = new[] {

        // ---------------------------------------------------------------
        // Import IUCN: the prerequisite for everything else. Two routes to the
        // IUCN dataset (CSV release vs the live API), plus an optional compare.
        // Grouped so the choice and the API sub-steps are clearly separated.
        // ---------------------------------------------------------------
        new FlowDefinition {
            Id = "iucn-import",
            Title = "Import IUCN data",
            Description = "Every other workflow reads the IUCN data imported here. Most workflows need only the CSV release (1 · From the CSV release). The API dataset (2 · From the IUCN API) is optional: it adds synonyms, past assessments and taxa missing from the CSV release, and it needs the CSV release imported first. List and chart commands read the CSV release unless run with `--dataset api`.",
            Steps = new[] {
                // ===== 1 · From the CSV release =====
                new FlowStep {
                    Id = "csv-download",
                    Title = "Download the release from iucnredlist.org (manual)",
                    Description = "Two searches on the Red List website, each result downloaded as a zip and saved into the IUCN CSV input folder. There is no command for this: the software never downloads the release for you.",
                    Commands = Array.Empty<string>(),
                    OutputSourceIds = new[] { "iucn-csv-input" },
                    Probe = FlowStepProbes.IucnCsvDownload,
                    Group = "1 · From the CSV release",
                    Note = "You need a free iucnredlist.org account to download search results. It takes two downloads because one download may contain at most 200,000 assessments, and a release has more (201,722 in 2026-2). When a search is over the limit, the search page says so in a yellow box. The first download is the species, and the second is the subspecies, varieties and subpopulations. The website changes from time to time; if the filters no longer match the guide below, aim for the same end result: two downloads that together contain every assessment, with nothing ticked under Geographical Scope or Taxonomy.",
                    GuideTitle = "How to download the two zips",
                    GuideSteps = new[] {
                        "Create a free account on iucnredlist.org and sign in. Only a signed-in user can download search results, and the finished file appears on your account page.",
                        "Open iucnredlist.org/search and, under Geographical Scope, remove the default filter Global. Leave Geographical Scope empty. Do not tick every scope instead: an empty filter places no restriction, but ticking every geographic scope quietly drops the assessments that have no scope recorded (25 of them in the 2026-2 release).",
                        "Under Include, leave only Species ticked, which is the default. Leave every other filter empty, Taxonomy too. This first download is the species (197,868 assessments in 2026-2).",
                        "Press Download at the top right of the search page and choose Search Results.",
                        "Work through the three-page form: describe what you intend to use the data for, answer whether the use is academic, research or educational, and agree to the terms of use.",
                        "The download appears on your account page, marked Preparing at first. Once that clears, download the zip from there.",
                        "Open the zip's file list and check that it has 20 CSV files, such as credits.csv, dois.csv and synonyms.csv. The 2026-2 downloads had all 20 with only Assessments and Taxonomy ticked under Download options on your account page. If a zip has only the assessments and taxonomy files, tick every option under Download options, press Save changes, and request the download again.",
                        "Run the second search: under Include, untick Species and tick Subspecies and varieties, and Subpopulations. Leave the other filters empty as before. This download is the other levels (3,854 assessments in 2026-2). Download it the same way.",
                        "Check the two counts: added together, they equal the number of assessments the search page shows when nothing is ticked under Include.",
                        "Save both zips, still zipped, in a release folder whose name includes the release version, for example D:\\datasets\\IUCN_CVS_2026-2. You can also give each download its own subfolder, such as D:\\datasets\\IUCN_CVS_2026-2\\2026-2 species. If a subfolder's name and the release folder's name include different release versions, `iucn import` stops before importing anything.",
                        "Keep one release per folder. The import picks up every zip anywhere below the folder, and refuses to mix two releases in one database.",
                        "Last, set [Datasets] IUCN_CVS_dir in paths.ini to that release folder. If you launch commands from these web pages rather than the command line, restart serve afterwards, because paths.ini is only read at startup.",
                    },
                },
                new FlowStep {
                    Id = "csv-import",
                    Title = "Import the IUCN CSV release",
                    Description = "Load the downloaded zips into the release's SQLite database. This is the quick route: for most workflows the CSV database is all you need.",
                    Commands = new[] { "iucn import" },
                    InputSourceIds = new[] { "iucn-csv-input" },
                    OutputSourceIds = new[] { "iucn-main" },
                    Probe = FlowStepProbes.IucnCsvImport,
                    Group = "1 · From the CSV release",
                    Note = "One run imports every zip below [Datasets] IUCN_CVS_dir, so both downloads go in together. When those zips are a different release from the one the configured database holds, the import creates a new file for them beside the old one, named IUCN_<version>.sqlite (for example IUCN_2026-2.sqlite), and prints the paths.ini line to change; the configured database is replaced only by a run with --force --replace-release. Zips already imported are skipped on a re-run. Afterwards the Data sources page shows the row counts, which you can compare against the result counts iucnredlist.org showed for each search.",
                },
                new FlowStep {
                    Id = "csv-repoint",
                    Title = "Point paths.ini at the new database & restart serve (manual)",
                    Description = "This step is needed when `iucn import` wrote the new release to a new file, named IUCN_<version>.sqlite (for example IUCN_2026-2.sqlite). Open paths.ini in a text editor, set [Datastore] IUCN_sqlite_from_cvs to that file, and restart serve. Until then, every other command and every page of this web UI read the old database.",
                    Commands = Array.Empty<string>(),
                    InputSourceIds = new[] { "iucn-main" },
                    Optional = true,
                    Probe = FlowStepProbes.IucnCsvRepoint,
                    Group = "1 · From the CSV release",
                    Note = "Until serve restarts with the new setting, this step's status is amber, and the line under the step title shows the database file serve is still using and the release that file contains. To check the setting: `show-paths` prints the path of the IUCN Red List database, and the Data sources page shows which release the IUCN Red List database contains. After the restart, the Wikipedia workflows, such as \"Wikipedia reports pipeline\", read the new release.",
                },

                // ===== 2 · From the IUCN API =====
                new FlowStep {
                    Id = "api-refresh-start",
                    Title = "Start a refresh of the API data (only for a new release)",
                    Description = "Mark everything downloaded before a date to be fetched again. Skip this the first time you build the API dataset: without it, the steps below only fetch what is missing.",
                    Commands = new[] { "iucn api refresh-start" },
                    InputSourceIds = new[] { "iucn-api-cache" },
                    OutputSourceIds = new[] { "iucn-api-cache" },
                    Optional = true,
                    Probe = FlowStepProbes.IucnApiRefresh,
                    Group = "2 · From the IUCN API",
                    Note = "Open Options and set --cutoff to a date just before the new release was published (UTC, for example 2026-06-16). With the default cutoff (now), the whole IUCN API cache is downloaded again. This step only stores the date: on every run, `iucn api cache-all --full` in \"Build or update the API dataset\" re-downloads everything downloaded before the stored date, so you enter the date once. A full API refresh is about 37 hours of downloading, and you can stop `iucn api cache-all --full` at any time; the next run continues with what is left. By default the API refresh also runs \"Discover extra taxa by family\" once and re-checks taxa and assessments for which the API returned HTTP 404 or 410, because a taxon missing from the previous release can be in the new one. --no-discovery turns off \"Discover extra taxa by family\", and --no-tombstones turns off the re-check.",
                },
                new FlowStep {
                    Id = "api-update",
                    Title = "Build or update the API dataset",
                    Description = "`iucn api cache-all --full` downloads species, subspecies, varieties and their assessments into the IUCN API cache, then rebuilds the IUCN API projection that `--dataset api` reads. During an API refresh it also runs \"Discover extra taxa by family\" and re-checks taxa and assessments that the API reported as gone (HTTP 404 or 410).",
                    Commands = new[] { "iucn api cache-all --full", "iucn api cache-all --full --status" },
                    InputSourceIds = new[] { "iucn-main" },
                    OutputSourceIds = new[] { "iucn-api-cache", "iucn-api-projected" },
                    Probe = FlowStepProbes.IucnApiUpdateAll,
                    Group = "2 · From the IUCN API",
                    Note = "You can stop `iucn api cache-all --full` at any time: each phase downloads only what is missing from the IUCN API cache (during an API refresh, also what was downloaded before the cutoff date), so the next run continues where the last one stopped. Before and after downloading, the command prints a table of its phases and the number of taxa and assessments in the IUCN API cache. `iucn api cache-all --full --status` prints only that and downloads nothing. The \"Step by step\" panel below has the same work as separate commands.",
                },
                new FlowStep {
                    Id = "api-cache-species",
                    Title = "Download species listed in the CSV release",
                    Description = "Download the taxon record and the assessments of every species in the IUCN Red List database from the IUCN API (v4) into the IUCN API cache. Run this step first when the IUCN API cache is empty.",
                    Commands = new[] { "iucn api cache-all" },
                    Probe = FlowStepProbes.IucnApiTaxa,
                    InputSourceIds = new[] { "iucn-main" },
                    OutputSourceIds = new[] { "iucn-api-cache" },
                    Section = FlowSection.StepByStep,
                    Group = "From the IUCN API",
                    Note = "`iucn api cache-all` runs cache-taxa, then cache-assessments, then cache-assessments --csv-missing. It reads the species list from the IUCN Red List database, so do \"Import the IUCN CSV release\" first. Re-running downloads only what is not cached yet; --force-taxa and --force-assessments download everything again.",
                },
                new FlowStep {
                    Id = "api-discover-by-family",
                    Title = "Discover extra taxa by family (no CSV needed)",
                    Description = "Download every taxon listed under any family on the IUCN API that is not yet in the IUCN API cache. This finds taxa missing from the CSV release: removed or delisted taxa, reclassified taxa, and taxa with only historical assessments. `iucn api cache-all --full` runs this step only during an API refresh.",
                    Commands = new[] { "iucn api discover-by-family" },
                    Probe = FlowStepProbes.IucnApiDiscovery,
                    InputSourceIds = new[] { "iucn-api-cache" },
                    OutputSourceIds = new[] { "iucn-api-cache" },
                    Optional = true,
                    Section = FlowSection.StepByStep,
                    Group = "From the IUCN API",
                    Note = "The command asks the IUCN API for the taxa of every family, one family at a time. It downloads taxon records only: the assessments of the taxa it finds are downloaded by `iucn api cache-assessments` (a button on each of the next two steps) or by the next run of `iucn api cache-all`. Under Options, --dry-run lists the taxa that are not in the IUCN API cache and downloads nothing, and --family Felidae,Canidae scans only the families listed.",
                },
                new FlowStep {
                    Id = "api-infraranks-cached",
                    Title = "Add subspecies & varieties of cached species",
                    Description = "This step downloads the subspecies and varieties listed in the species records in the IUCN API cache, then downloads their assessments. It works from the IUCN API cache alone and does not need the CSV import.",
                    Commands = new[] { "iucn api cache-infraranks", "iucn api cache-assessments" },
                    Probe = FlowStepProbes.IucnApiInfraranks,
                    InputSourceIds = new[] { "iucn-api-cache" },
                    OutputSourceIds = new[] { "iucn-api-cache" },
                    Optional = true,
                    Section = FlowSection.StepByStep,
                    Group = "From the IUCN API",
                    Note = "If \"Import the IUCN CSV release\" is done, run \"Add subspecies & varieties, including CSV-listed ones\" instead: it does everything this step does, and also downloads subspecies and varieties whose species is not assessed. cache-infraranks queues the assessments of each subspecies and variety it downloads, and cache-assessments downloads the queue. Re-running skips what is already cached, and subspecies and varieties the API answered \"not found\" (HTTP 404) for.",
                },
                new FlowStep {
                    Id = "api-infraranks-csv",
                    Title = "Add subspecies & varieties, including CSV-listed ones",
                    Description = "Download the subspecies and varieties listed in cached species records and in the IUCN Red List database, then their assessments. Assessed subspecies and varieties whose species is not assessed are listed only in the IUCN Red List database, so only this step downloads them.",
                    Commands = new[] { "iucn api cache-infraranks --from-csv", "iucn api cache-assessments" },
                    Probe = FlowStepProbes.IucnApiInfraranks,
                    InputSourceIds = new[] { "iucn-api-cache", "iucn-main" },
                    OutputSourceIds = new[] { "iucn-api-cache" },
                    Optional = true,
                    Section = FlowSection.StepByStep,
                    Group = "From the IUCN API",
                    Note = "Run this step instead of \"Add subspecies & varieties of cached species\" once \"Import the IUCN CSV release\" is done. `iucn api cache-all --full` runs the same command, cache-infraranks --from-csv. Re-running skips subspecies and varieties already cached, and those the API answered \"not found\" (HTTP 404) for.",
                },
                new FlowStep {
                    Id = "api-csv-missing",
                    Title = "Download CSV assessments missing from the API cache",
                    Description = "`iucn api cache-assessments --csv-missing` downloads every assessment in the IUCN Red List database (the CSV release) that is not in the IUCN API cache. Most of these are subpopulation assessments: no taxon record in the IUCN API cache lists them, so the other steps never download them.",
                    Commands = new[] { "iucn api cache-assessments --csv-missing" },
                    InputSourceIds = new[] { "iucn-main", "iucn-api-cache" },
                    OutputSourceIds = new[] { "iucn-api-cache" },
                    Optional = true,
                    Section = FlowSection.StepByStep,
                    Group = "From the IUCN API",
                    Note = "`iucn api cache-all` runs this step after cache-assessments on every run, with or without --full. For release 2026-1, this step downloaded 304 assessments: 303 subpopulations and 1 variety. Assessments the API answered \"not found\" (HTTP 404) for are left out unless you add --retry-tombstones.",
                },
                new FlowStep {
                    Id = "api-stale-latest",
                    Title = "Download again assessments with an out-of-date latest flag",
                    Description = "`iucn api cache-assessments --stale-latest` compares the latest flag of each cached assessment (whether it is the taxon's current assessment) with the flag for the same assessment in its taxon record. When the two differ and the assessment was downloaded before the taxon record, it downloads the assessment again.",
                    Commands = new[] { "iucn api cache-assessments --stale-latest" },
                    InputSourceIds = new[] { "iucn-api-cache" },
                    OutputSourceIds = new[] { "iucn-api-cache" },
                    Optional = true,
                    Section = FlowSection.StepByStep,
                    Group = "From the IUCN API",
                    Note = "This step reads every cached assessment, which can take a minute. `iucn api cache-all` runs this step when given --full or --stale-latest. When the taxon record is the older copy, the command lists those taxa and the `iucn api cache-taxa --refresh-before` command that downloads their taxon records again. Assessments the API answered \"not found\" (HTTP 404) for are left out unless you add --retry-tombstones.",
                },
                new FlowStep {
                    Id = "api-project-view",
                    Title = "Project the API cache for list/chart generation",
                    Description = "`iucn api project-view` builds the IUCN API projection, a separate database, from the latest assessment of each taxon in the IUCN API cache. The projection has the same tables and view as the IUCN Red List database, so `wikipedia generate-lists` and `wikipedia generate-charts` can read it when run with `--dataset api`.",
                    Commands = new[] { "iucn api project-view" },
                    Probe = FlowStepProbes.IucnApiProjection,
                    InputSourceIds = new[] { "iucn-api-cache" },
                    OutputSourceIds = new[] { "iucn-api-projected" },
                    Section = FlowSection.StepByStep,
                    Group = "From the IUCN API",
                    Note = "Run this step after the download commands have finished (`iucn api cache-all`, `iucn api discover-by-family`, `iucn api cache-infraranks`, `iucn api cache-assessments`); `iucn api cache-all --full` runs it as its last phase. When the latest assessment of any taxon is not downloaded yet, the projection is partial: the command still writes it, without those taxa, but the job shows as failed (exit code 2) unless --allow-partial is ticked under Options. Afterwards, `wikipedia generate-lists --dataset api` and `wikipedia generate-charts --dataset api` read the projection.",
                },

                // ===== 3 · Compare CSV vs API =====
                new FlowStep {
                    Id = "compare-datasets",
                    Title = "Compare CSV vs API",
                    Description = "Check that the two datasets agree before choosing which one the Wikipedia lists and charts are generated from (they read the CSV dataset unless run with `--dataset api`). The card \"IUCN dataset comparison — CSV vs API\" on the Data sources page shows the two side by side (release version, totals, counts per category, coverage), and `iucn count-scopes --compare` writes a report with the counts of each taxa group in both datasets.",
                    Commands = new[] { "iucn count-scopes --compare" },
                    InputSourceIds = new[] { "iucn-main", "iucn-api-projected" },
                    Optional = true,
                    Group = "3 · Compare the two datasets",
                    Note = "Runs `iucn count-scopes --compare` to diff the CSV and API datasets side by side — global-species (canonical) and subspecies/variety (infra) counts per taxa group. Small deltas are expected: the API omits taxa with no current assessment, and can't enumerate orphan infrataxa (assessed subspecies of unassessed species). Open the Data sources tab for the visual comparison.",
                    OutputPatterns = new[] {
                        new FlowOutputPattern { Root = "reports", Pattern = "iucn-count-scopes-compare-*.md", Label = "Count-scope compare" },
                    },
                },
            },
            // No Outputs links: this flow produces databases, which the steps' Outputs lists and the
            // Data sources page already show. A link here could only open the reports folder.
        },

        // ---------------------------------------------------------------
        // Update Catalogue of Life: import a new CoL release, repoint config,
        // then refresh every local store/output that reads CoL. Written as a
        // guide for someone with little background: each step says why it's
        // needed, whether it downloads pages, and what is left stale if you
        // skip it. CoL is enrichment, not a hard dependency — most steps
        // degrade gracefully, but their *outputs* freeze on the old release
        // until re-run. Grouped: import & repoint → refresh derived data →
        // discover new matches (downloads) → regenerate outputs, plus a
        // Maintenance panel for cleanup and a full from-scratch rebuild.
        // ---------------------------------------------------------------
        new FlowDefinition {
            Id = "col-update",
            Title = "Update Catalogue of Life",
            Description = "Import a new Catalogue of Life (CoL) release, then rebuild the outputs that use CoL data: the Common names store, the Red List audit site and the Wikipedia lists. Optional steps also search Wikidata and Wikipedia, using the new release's synonyms, for IUCN taxa that have no Wikidata item or Wikipedia article. One step is done by hand: edit paths.ini to point at the new CoL database, then restart serve. Each output is based on the previous CoL release until the step that builds it is run again.",
            Steps = new[] {
                // ===== 1 · Import & repoint =====
                new FlowStep {
                    Id = "col-import",
                    Title = "Import the new CoL release",
                    Description = "Load the new ColDP zip from the CoL input folder into a version-named SQLite database. The starting point — everything below reads this file.",
                    Commands = new[] { "col import" },
                    InputSourceIds = new[] { "col-input" },
                    OutputSourceIds = new[] { "col-sqlite" },
                    Group = "1 · Import & repoint",
                    Probe = FlowStepProbes.ColImport,
                    Note = "`col import` builds col_coldp_<label>.sqlite for each ColDP zip in Datasets:COL_dir, where <label> is the release alias from the zip's metadata.yaml with spaces replaced by underscores (alias \"COL26.5 XR\" gives col_coldp_COL26.5_XR.sqlite). A new release therefore gets a new database file, and the previous one stays on disk until you delete it ('Delete old CoL leftovers (manual)' under Maintenance). Each database is over 10 GB and the import takes tens of minutes. Clicking the `col import` button starts the import at once, without --force: complete databases are skipped, incomplete databases (the import stopped before the end, or the file cannot be opened) are deleted and rebuilt, and missing databases are built. To delete and rebuild every database, open Options, tick --force and click \"Run (confirm)\"; the page asks you to confirm before the import starts.",
                },
                new FlowStep {
                    Id = "repoint-paths",
                    Title = "Repoint paths.ini & restart serve (manual)",
                    Description = "Point the config at the new file, then restart the web server so it picks up the change. No command — you edit paths.ini by hand.",
                    Commands = Array.Empty<string>(),
                    InputSourceIds = new[] { "col-sqlite" },
                    OutputSourceIds = new[] { "col-sqlite" },
                    Group = "1 · Import & repoint",
                    Probe = FlowStepProbes.ColRepoint,
                    Note = "Set [Datastore] COL_sqlite to the new col_coldp_<label>.sqlite file and [Datasets] COL_dir to the folder with the new release's zip, then restart serve. serve reads paths.ini only when it starts, so until the restart the web UI still reads the old CoL database; `show-paths` on the Run command page shows the edited values straight away. After the restart, the 'Loaded:' line at the top of this page and the 'Catalogue of Life version' card on the Data sources page show the new release, and this step's status line warns if COL_sqlite and COL_dir hold different releases.",
                },
                new FlowStep {
                    Id = "verify-col",
                    Title = "Verify the new database",
                    Description = "Confirm the new DB opens, is fully populated, and is the release you expect.",
                    Commands = new[] { "col report-nameusage-fields", "col report-subgenus-homonyms" },
                    InputSourceIds = new[] { "col-sqlite" },
                    OutputSourceIds = new[] { "reports" },
                    Optional = true,
                    Group = "1 · Import & repoint",
                    Note = "Check the 'Database:' line in the output of `col report-nameusage-fields`: if it names the new file, COL_sqlite points at the new release, and the 'Rows in table:' line should show millions of rows. `col report-subgenus-homonyms` runs a heavier query to check that the new database answers queries; its output ends with 'Potential homonyms found:' and a count. If the import did not finish, the 'Loaded:' line at the top of this page says 'import incomplete'.",
                },

                // ===== 2 · Refresh derived data =====
                new FlowStep {
                    Id = "common-names",
                    Title = "Re-aggregate common names",
                    Description = "Pull the new release's English vernacular names and synonyms into the Common names store.",
                    Commands = new[] { "common-names aggregate", "common-names aggregate --source col --replace" },
                    InputSourceIds = new[] { "col-sqlite", "iucn-main" },
                    OutputSourceIds = new[] { "common-names" },
                    Group = "2 · Refresh derived data",
                    Probe = FlowStepProbes.ColRebuildNames,
                    Note = "Imports the new release's English vernacular names and scientific-name synonyms from Catalogue of Life into the Common names store. It downloads nothing and is safe to run twice. By default it only adds and updates: names this release dropped stay in the store, and the old release's Catalogue of Life ids stay attached to their species. Catalogue of Life reissues those ids between releases, so a leftover id can attach one of the new names to the wrong species. To avoid that, run it with --replace (the second command button below): that deletes the Catalogue of Life names, synonyms and ids already in the store before importing, leaving the store matching this release exactly. Names from IUCN, Wikidata and Wikipedia are kept either way. `common-names init` is not needed after a CoL update: it adds the taxa of the IUCN Red List database and the capitalization rules from caps.txt to the Common names store, and does not read Catalogue of Life.",
                },
                new FlowStep {
                    Id = "redlist-audit",
                    Title = "Rebuild the Red List audit site",
                    Description = "Regenerate the audit site so its Catalogue-of-Life crosscheck page reflects the new release.",
                    Commands = new[] { "redlist audit-site" },
                    InputSourceIds = new[] { "col-sqlite", "iucn-main" },
                    OutputSourceIds = new[] { "reports" },
                    Group = "2 · Refresh derived data",
                    Probe = FlowStepProbes.ColRebuildAudit,
                    Note = "`redlist audit-site` builds its 'Catalogue of Life crosscheck' pages from the CoL database that COL_sqlite points at, so run it after the repoint; `iucn report-col-crosscheck` is not needed first. The site is written to <reports_dir>/redlist-audit-2026/ (open index.html) and names the CoL release it used under 'Catalogue of Life reference'. A run with --limit is written to <reports_dir>/redlist-audit-2026-limited/ instead, and does not mark this step as done. If COL_sqlite points at a missing file or a database with no nameusage table, `redlist audit-site` skips the 'Catalogue of Life crosscheck' pages, the job still succeeds, and its output says 'skipped col-crosscheck'. The crosscheck pages from the earlier run then stay in the folder and still show the previous CoL release, and the output has a line that starts 'Kept N files from an earlier run'. To replace them, correct COL_sqlite in paths.ini, restart serve and run `redlist audit-site` again.",
                },
                new FlowStep {
                    Id = "iucn-crosscheck",
                    Title = "IUCN ↔ CoL crosscheck report",
                    Description = "Optional standalone crosscheck text report (the audit site above already covers this).",
                    Commands = new[] { "iucn report-col-crosscheck" },
                    InputSourceIds = new[] { "iucn-main", "col-sqlite" },
                    OutputSourceIds = new[] { "reports" },
                    Optional = true,
                    Group = "2 · Refresh derived data",
                    Note = "`iucn report-col-crosscheck` writes iucn-col-crosscheck-*.txt to the reports folder, one file per run. For each IUCN taxon, the file reports whether the name is in CoL, whether CoL treats the name as accepted or as a synonym, and whether the authority and the classification (kingdom to genus) match. The header gives the path of the CoL database used. A jump in authority mismatches after a CoL update can mean the release renamed the authorship column: the tool then finds no authorship column and treats every CoL authority as empty.",
                    OutputPatterns = new[] {
                        new FlowOutputPattern { Root = "reports", Pattern = "iucn-col-crosscheck-*.txt", Label = "Crosscheck report" },
                    },
                },

                // ===== 3 · Discover new matches (downloads) =====
                new FlowStep {
                    Id = "wikidata-discover",
                    Title = "Search Wikidata for the taxa still without an item",
                    Description = "Search Wikidata for each IUCN taxon that still has no Wikidata item, using its scientific name and now the new release's synonyms. Existing matches are never changed.",
                    Commands = new[] { "wikidata backfill-iucn", "wikidata cache-entities" },
                    InputSourceIds = new[] { "col-sqlite", "iucn-main", "wikidata-cache" },
                    OutputSourceIds = new[] { "wikidata-cache" },
                    Optional = true,
                    Probe = FlowStepProbes.WikidataSearch,
                    Group = "3 \u00b7 Search for new matches (downloads)",
                    Note = "After a Catalogue of Life update, open Options next to `wikidata backfill-iucn`, tick --retry-missing and click Run, so taxa that had no match last time are searched again with the new CoL synonyms. Without --retry-missing, `wikidata backfill-iucn` searches only taxa never searched before. Then run `wikidata cache-entities` to download the matched Wikidata items. Each match listed in the job output links a taxon that had no Wikidata item. This step downloads from Wikidata.",
                },
                new FlowStep {
                    Id = "wikipedia-discover",
                    Title = "Look for articles for the taxa that have none",
                    Description = "Run the three commands in order: the first queues possible article titles (now including the new CoL release's synonyms), the second downloads those pages, and the third matches taxa to the downloaded pages.",
                    Commands = new[] { "wikipedia match-taxa", "wikipedia fetch-pages --awaited-only --newest-first", "wikipedia match-taxa" },
                    InputSourceIds = new[] { "col-sqlite", "iucn-main", "wikidata-cache", "wikipedia-cache" },
                    OutputSourceIds = new[] { "wikipedia-cache" },
                    Optional = true,
                    Probe = FlowStepProbes.WikipediaFetchAwaited,
                    Group = "3 \u00b7 Search for new matches (downloads)",
                    Note = "Run 'Search Wikidata for the taxa still without an item' first, because `wikipedia match-taxa` also finds article titles through Wikidata sitelinks. The first `wikipedia match-taxa` matches taxa to pages already downloaded and queues other possible article titles. `wikipedia fetch-pages --awaited-only --newest-first` downloads the queued titles that could be the article of a taxon with no article yet. The second `wikipedia match-taxa` records each match, or that the taxon has no article. Taxa that already have a matched article are skipped unless you add --reprocess-matched.",
                },

                // ===== 4 · Regenerate outputs =====
                new FlowStep {
                    Id = "col-placement",
                    Title = "Build the CoL placement and report",
                    Description = "Save the CoL groups that can appear in list headings between IUCN's ranks, and write a report on them to read before regenerating the lists.",
                    Commands = new[] { "col build-placement --report" },
                    InputSourceIds = new[] { "iucn-main", "col-sqlite" },
                    OutputSourceIds = Array.Empty<string>(),
                    Optional = true,
                    Group = "4 · Regenerate outputs",
                    Probe = FlowStepProbes.ColPlacement,
                    Note = "When the CoL placement is missing or out of date, `wikipedia generate-lists` builds it before generating, so run this step only if you want to read the report before regenerating the lists. The report lists, for each IUCN class and order, the CoL groups placed under it with their species counts, and the CoL groups that were not placed, with the reason for each. The placement is saved in a .placement.sqlite file next to the CoL database (65 MB in December 2026), with a placement for each IUCN database it was built from. The first build after a CoL update takes about 2 minutes, because it matches every IUCN global species (180,090 in release 2026-2) to CoL; later builds reuse those matches and take about 5 seconds.",
                },
                new FlowStep {
                    Id = "generate-lists",
                    Title = "Regenerate Wikipedia lists",
                    Description = "Rebuild the .wikitext lists with the re-aggregated common names, the article links found in group 3, and the new CoL release's suborders, subfamilies, tribes and other taxa between IUCN's ranks as section headings.",
                    Commands = new[] { "wikipedia generate-lists" },
                    InputSourceIds = new[] { "iucn-main", "col-sqlite", "common-names", "wikipedia-cache" },
                    OutputSourceIds = Array.Empty<string>(),
                    Group = "4 · Regenerate outputs",
                    Probe = FlowStepProbes.ColRebuildLists,
                    Note = "Run 'Re-aggregate common names' and the steps under '3 · Search for new matches (downloads)' first, so the lists get the new common names and article links. Then run `wikipedia generate-lists` for every list, without --list, --status or --taxa-group: this step's status line checks only the newest .wikitext file, so it shows done even when some lists still use the previous CoL release. The first run after a CoL update also builds the CoL placement, which takes about 2 minutes, unless 'Build the CoL placement and report' has run since the update. `wikipedia generate-charts` does not use CoL, so charts need no re-run. `wikipedia generate-lists` works out the ambiguous common names (names shared by two or more taxa of the same kingdom in the Common names store) each time it runs, and uses each of these names for at most one taxon of that kingdom: the taxon that has the name from the highest-priority source. `common-names report --report ambiguous` lists these names and shows which taxon each name is used for.",
                    OutputPatterns = new[] {
                        new FlowOutputPattern { Root = "wikipedia-output", Pattern = "*.wikitext", Label = "Lists" },
                    },
                },

                // -------- Maintenance (only when needed) --------
                new FlowStep {
                    Id = "coverage-check",
                    Title = "Check Wikidata coverage",
                    Description = "Read-only count of the IUCN taxa matched to a Wikidata item, including matches through the synonyms in the Catalogue of Life database that COL_sqlite points at when the step runs.",
                    Commands = new[] { "wikidata report-coverage" },
                    InputSourceIds = new[] { "iucn-main", "wikidata-cache" },
                    Optional = true,
                    Section = FlowSection.Maintenance,
                    Note = "`wikidata report-coverage` counts the IUCN taxa matched to a cached Wikidata item, by match method: P627, scientific name, or synonym (IUCN synonyms and the CoL synonyms in the database that COL_sqlite points at). To see what the new CoL release added, run it before and after the group 3 search steps and compare the counts. This step downloads nothing.",
                },
                new FlowStep {
                    Id = "cleanup-orphans",
                    Probe = FlowStepProbes.ColCleanup,
                    Title = "Delete old CoL leftovers (manual)",
                    Description = "Delete the databases (about 13 to 15 GB each) and .placement.sqlite files of earlier CoL releases, and every .enrich-cache.sqlite file.",
                    Commands = Array.Empty<string>(),
                    InputSourceIds = new[] { "col-sqlite" },
                    Optional = true,
                    Section = FlowSection.Maintenance,
                    Note = "Delete these files by hand after the repoint, because nothing reads them any more: the previous release's col_coldp_<oldlabel>.sqlite (about 13 GB), its col_coldp_<oldlabel>.sqlite.placement.sqlite, every .enrich-cache.sqlite file (including the current release's, which is now unused), and any -wal and -shm files beside them. Keep the current release's .placement.sqlite, which `wikipedia generate-lists` reads.",
                },
                new FlowStep {
                    Id = "full-rebuild-names",
                    Title = "Rebuild the Common names store from scratch (manual + command)",
                    Description = "Delete the Common names store and build it again from every source.",
                    Commands = new[] { "common-names init", "common-names aggregate" },
                    InputSourceIds = new[] { "iucn-main", "col-sqlite" },
                    OutputSourceIds = new[] { "common-names" },
                    Optional = true,
                    Section = FlowSection.Maintenance,
                    Note = "Not part of a normal release update: `common-names aggregate --source col --replace` in the Re-aggregate step above already makes the store match the new Catalogue of Life release. Use this only when the store itself looks wrong (for example after an interrupted import, or when several sources need clearing at once): delete the store's SQLite file by hand, then run init, then aggregate. Rebuilding takes far longer than a re-aggregate, and any hand edits made to the store are lost."
                },
            },
            Outputs = new[] {
                new FlowResource { Label = "Red List audit site", Root = "reports", Path = "redlist-audit-2026", Kind = "directory",
                    Description = "The rebuilt static audit site (open index.html); its CoL-crosscheck page reflects the new release." },
                new FlowResource { Label = "Wikipedia lists", Root = "wikipedia-output", Path = "", Kind = "directory",
                    Description = ".wikitext list files from `wikipedia generate-lists`. After 'Regenerate Wikipedia lists', the section headings include the new CoL release's groups, such as suborders, subfamilies and tribes." },
                new FlowResource { Label = "Reports output", Root = "reports", Path = "", Kind = "directory",
                    Description = "Text files from `iucn report-col-crosscheck` and `col report-nameusage-fields`." },
            },
        },

        // ---------------------------------------------------------------
        // Wiki Reports: the full pipeline that produces Wikipedia output.
        // ---------------------------------------------------------------
        new FlowDefinition {
            Id = "wiki-reports",
            Title = "Wikipedia reports pipeline",
            Description = "Import the source data (group 1), run `wikipedia update` (group 2), build the common names (group 3), then generate the Wikipedia lists and charts (group 4). `wikipedia update` runs the Wikidata and Wikipedia download, search, queue and match commands in priority order, skipping any step with nothing to do, and can be stopped and re-run at any time without losing finished work. To run its commands one at a time, open \"Step by step\"; the lowest-priority work, \"Re-download old copies\", is in \"Maintenance\".",
            Steps = new[] {
                // -------- Pipeline (core path) --------
                new FlowStep {
                    Id = "iucn-import",
                    Title = "Import IUCN Red List CSVs",
                    Description = "`iucn import` imports the downloaded zips of the IUCN CSV release into the IUCN Red List database, which the steps in groups 2 to 4 read.",
                    Commands = new[] { "iucn import" },
                    InputSourceIds = new[] { "iucn-csv-input" },
                    OutputSourceIds = new[] { "iucn-main" },
                    Probe = FlowStepProbes.IucnCsvImport,
                    Group = "1 \u00b7 Source data",
                    Note = "Each IUCN release goes in its own database file, IUCN_<version>.sqlite. When the database in paths.ini holds a different release, `iucn import` creates the new file beside it and prints the paths.ini line to change; restart serve after changing it. The \"Import IUCN data\" workflow (first tab) covers the import in more detail, and the IUCN API route.",
                },
                new FlowStep {
                    Id = "col-import",
                    Title = "Import Catalogue of Life",
                    Description = "`col import` imports the ColDP zip of a Catalogue of Life release into the Catalogue of Life database. The lists then get CoL groups between IUCN's ranks (suborders, subfamilies, tribes) as section headings, the Common names store gets CoL common names and synonyms, and the Wikidata and Wikipedia searches also try CoL synonyms. Without it, the lists have IUCN's ranks only.",
                    Commands = new[] { "col import" },
                    InputSourceIds = new[] { "col-input" },
                    OutputSourceIds = new[] { "col-sqlite" },
                    Optional = true,
                    Probe = FlowStepProbes.ColImport,
                    Group = "1 \u00b7 Source data",
                },
                new FlowStep {
                    Id = "wiki-update",
                    Title = "Update the Wikidata and Wikipedia caches",
                    Description = "`wikipedia update` finds Wikidata items with P627 or P141, downloads them, searches Wikidata for taxa still without an item, queues Wikipedia titles, matches taxa to articles, downloads the candidate pages of taxa with no matched article, and matches those taxa again. It skips steps with nothing to do.",
                    Commands = new[] { "wikipedia update", "wikipedia update --status", "wikipedia update --include-rest" },
                    InputSourceIds = new[] { "iucn-main" },
                    OutputSourceIds = new[] { "wikidata-cache", "wikipedia-cache" },
                    Probe = FlowStepProbes.WikiUpdateAll,
                    Group = "2 · Update the caches",
                    Note = "Re-running is safe: finished downloads are kept, and the next run continues where the last one stopped. The first button, `wikipedia update`, has no download cap unless you set --limit <N> under Options; --until-done repeats the steps until nothing is left or a round makes no progress. The second, `wikipedia update --status`, shows what each step would do and downloads nothing. The third, `wikipedia update --include-rest`, also retries failed downloads and downloads the low-priority titles (higher taxa, synonyms and redirect targets). \"Step by step\" has the same steps as separate commands.",
                },
                new FlowStep {
                    Id = "wikidata-seed",
                    Title = "Find Wikidata items for IUCN taxa",
                    Description = "Add every Wikidata item with P627 (IUCN taxon ID) or P141 (IUCN conservation status) to the Wikidata download queue. The next step, \"Download the queued Wikidata items\", downloads the item data.",
                    Commands = new[] { "wikidata seed-taxa", "wikidata cache-all" },
                    InputSourceIds = new[] { "iucn-main" },
                    OutputSourceIds = new[] { "wikidata-cache" },
                    Probe = FlowStepProbes.WikidataSweep,
                    Section = FlowSection.StepByStep,
                    Group = "Wikidata",
                    Note = "The first button, `wikidata seed-taxa`, reads the Wikidata items with P627 or P141 in Q-number order and queues the ones not yet cached. It is much faster than the one-taxon-at-a-time search in \"Search for the taxa still without an item\". Each run continues from where the last one stopped, so it misses items that gained P627 or P141 after the sweep passed their Q-number; `wikidata seed-taxa --reset-cursor` (under \"Re-download old copies\" in Maintenance) starts again from the first Q-number. The second button, `wikidata cache-all`, runs the sweep and then downloads the queue.",
                },
                new FlowStep {
                    Id = "wikidata-download",
                    Title = "Download the queued Wikidata items",
                    Description = "Fetch the entity data for every queued id, and index the scientific names inside it.",
                    Commands = new[] { "wikidata cache-entities" },
                    InputSourceIds = new[] { "wikidata-cache" },
                    OutputSourceIds = new[] { "wikidata-cache" },
                    Probe = FlowStepProbes.WikidataDownload,
                    Section = FlowSection.StepByStep,
                    Group = "Wikidata",
                    Note = "Re-running is safe: items already downloaded are skipped. As it downloads each item, `wikidata cache-entities` adds the item's scientific names to the name index and extracts its P141 statements, so \"Rebuild Wikidata lookup indexes\" (Maintenance) is normally not needed. --failed-only retries only failed downloads; --refresh-only with --max-age-hours <N> re-downloads items older than N hours and leaves never-downloaded items in the queue.",
                },
                new FlowStep {
                    Id = "wikidata-search",
                    Title = "Search for the taxa still without an item",
                    Description = "For IUCN taxa the sweep did not cover, search Wikidata by scientific name and synonyms, then download what it finds.",
                    Commands = new[] { "wikidata backfill-iucn", "wikidata cache-entities" },
                    InputSourceIds = new[] { "iucn-main", "wikidata-cache" },
                    OutputSourceIds = new[] { "wikidata-cache" },
                    Optional = true,
                    Probe = FlowStepProbes.WikidataSearch,
                    Section = FlowSection.StepByStep,
                    Group = "Wikidata",
                    Note = "This search checks one taxon at a time, so it is much slower than \"Find Wikidata items for IUCN taxa\"; run that step first. It searches only taxa with no linked Wikidata item, by scientific name and then by synonyms from the IUCN API cache and the Catalogue of Life database, so every match it reports is a new link. Taxa searched before without a match are skipped: --retry-missing searches them again (worth doing after a Catalogue of Life update adds synonyms), and --retry-missing-after <DAYS> only those last searched more than DAYS days ago. Items found go into the download queue; the second button, `wikidata cache-entities`, downloads them.",
                },
                new FlowStep {
                    Id = "wikipedia-queue",
                    Title = "Queue Wikipedia titles",
                    Description = "Add candidate page titles to the download queue: the English Wikipedia links on cached Wikidata items, plus class, order and family names from IUCN.",
                    Commands = new[] { "wikipedia enqueue-wikidata", "wikipedia enqueue-taxa" },
                    InputSourceIds = new[] { "iucn-main", "wikidata-cache" },
                    OutputSourceIds = new[] { "wikipedia-cache" },
                    Probe = FlowStepProbes.WikipediaQueue,
                    Section = FlowSection.StepByStep,
                    Group = "Wikipedia",
                    Note = "Both commands only add titles; nothing is downloaded here. Re-running skips titles already queued unless you pass --force-refresh or --refresh-days, and a refreshed title keeps its existing match and cached page until the new copy arrives. Run the Wikidata steps first, because the article titles come from the cached items.",
                },
                new FlowStep {
                    Id = "wikipedia-match",
                    Title = "Match taxa to articles",
                    Description = "Work out which article belongs to each IUCN taxon, and queue candidate titles for the taxa that have none.",
                    Commands = new[] { "wikipedia match-taxa" },
                    InputSourceIds = new[] { "iucn-main", "wikidata-cache", "wikipedia-cache" },
                    OutputSourceIds = new[] { "wikipedia-cache" },
                    Probe = FlowStepProbes.WikipediaMatch,
                    Section = FlowSection.StepByStep,
                    Group = "Wikipedia",
                    Note = "Match, download, match again. The first run picks candidate titles and queues them without making any network calls; \"Download the pages taxa are waiting on\" (two steps below) downloads them; the second run, that step's second button, reads the downloaded pages and records each taxon's matched article, or that it has no article. Taxa already matched are left alone unless you pass --reprocess-matched. Candidates come from Wikidata site links, IUCN and Catalogue of Life synonyms, scientific names in cached taxoboxes, and redirects.",
                },
                new FlowStep {
                    Id = "wikipedia-titles-dump",
                    Title = "Import the all-titles dump",
                    Description = "Download English Wikipedia's list of every article and redirect title (published about twice a month) as a local check for which queued titles exist at all.",
                    Commands = new[] { "wikipedia titles-dump" },
                    InputSourceIds = Array.Empty<string>(),
                    OutputSourceIds = new[] { "wikipedia-cache" },
                    Optional = true,
                    Probe = FlowStepProbes.WikipediaTitlesDump,
                    Section = FlowSection.StepByStep,
                    Group = "Wikipedia",
                    Note = "One download (about 90 MB) instead of one API call per queued title. A queued title that is not in the list almost certainly has no page on Wikipedia, so with the dump imported, `wikipedia fetch-pages --exists-first` downloads the queued titles that are in the list first and the others last. The list has titles only (redirects included) and no page text, so importing it changes no matches and downloads no pages. Re-running checks for a newer dump and re-imports only when there is one; an interrupted download resumes where it stopped.",
                },
                new FlowStep {
                    Id = "wikipedia-fetch-awaited",
                    Title = "Download the pages taxa are waiting on",
                    Description = "Download the queued Wikipedia pages for every candidate title of each IUCN taxon with no matched article yet. The most recently queued titles are downloaded first.",
                    Commands = new[] { "wikipedia fetch-pages --awaited-only --newest-first", "wikipedia match-taxa" },
                    InputSourceIds = new[] { "wikipedia-cache" },
                    OutputSourceIds = new[] { "wikipedia-cache" },
                    Probe = FlowStepProbes.WikipediaFetchAwaited,
                    Section = FlowSection.StepByStep,
                    Group = "Wikipedia",
                    Note = "The queue holds far more titles than the taxa themselves need, because higher taxa, synonyms and redirect targets are queued too. --awaited-only narrows it to pages a taxon is waiting on, and --newest-first takes the titles queued most recently, which after a release update are the new taxa. It downloads only what has not been downloaded, so it can be stopped and resumed; add --limit to stop after a set number. Run match-taxa again afterwards (the second button) to settle the matches for the pages that arrived.",
                },
                new FlowStep {
                    Id = "wikipedia-fetch-rest",
                    Title = "Download the rest of the queue",
                    Description = "Fetch the remaining queued titles: higher taxa, synonyms and redirect targets.",
                    Commands = new[] { "wikipedia fetch-pages", "wikipedia fetch-pages --exists-first" },
                    InputSourceIds = new[] { "wikipedia-cache" },
                    OutputSourceIds = new[] { "wikipedia-cache" },
                    Optional = true,
                    Probe = FlowStepProbes.WikipediaFetchRest,
                    Section = FlowSection.StepByStep,
                    Group = "Wikipedia",
                    Note = "The titles left in the Wikipedia titles queue after \"Download the pages taxa are waiting on\" are higher taxa, synonyms and redirect targets. They help resolve redirects and synonyms, but the lists do not need them. There can be hundreds of thousands, which take days to download, so use --limit <N> to spread the work over several sessions; each run continues where the last one stopped. With the all-titles dump imported, the second button, `wikipedia fetch-pages --exists-first`, downloads titles that exist on Wikipedia first and likely redlinks last. If you run this step's buttons directly, run \"Remove titles that cannot be articles\" (Maintenance) first; `wikipedia update` does that itself.",
                },
                new FlowStep {
                    Id = "common-names",
                    Title = "Aggregate common names",
                    Description = "Build the unified common-name store across IUCN, Wikidata, Wikipedia, and COL.",
                    Commands = new[] { "common-names init", "common-names aggregate" },
                    InputSourceIds = new[] { "iucn-main", "wikidata-cache", "wikipedia-cache", "col-sqlite" },
                    OutputSourceIds = new[] { "common-names" },
                    Group = "3 \u00b7 Common names",
                    Note = "`common-names init` (first button) adds every taxon in the IUCN Red List database to the common names store and imports the capitalization rules from rules/caps.txt. `common-names aggregate` (second button) then reads common names from the IUCN API cache, the Wikidata cache, the Wikipedia cache and the Catalogue of Life database. Neither command downloads anything. A re-run adds and updates names but never removes one; after a source's cache or database is refreshed, `common-names aggregate --source wikidata --replace` (or wikipedia, col or iucn) replaces that source's names. `common-names sources` lists when each source was last aggregated and replaced.",
                },
                // Replaces the old "Find ambiguous common names" step. Its command,
                // `common-names detect-conflicts`, has been removed: it filled a table nothing read.
                // generate-lists works out ambiguous names from the common names on each run, and
                // this report reads the same verdicts (CommonNameStore.QueryAmbiguousNames,
                // AmbiguousNames), so it shows exactly which taxon the lists give each shared name.
                new FlowStep {
                    Id = "ambiguous-names-report",
                    Title = "List ambiguous common names",
                    Description = "Write a report of the ambiguous common names (names shared by two or more taxa of the same kingdom in the Common names store), showing which taxon the Wikipedia lists and the public site use each name for.",
                    Commands = new[] { "common-names report --report ambiguous" },
                    InputSourceIds = new[] { "common-names" },
                    OutputSourceIds = new[] { "reports" },
                    Optional = true,
                    Group = "3 \u00b7 Common names",
                    Note = "The report has a table for each ambiguous name in each kingdom, with a row for each taxon of that kingdom that has the name: the taxon's kingdom, the sources of the name, and whether the Wikipedia lists and the public site use the name for that taxon (Uses This Name). The report uses the same rule as `wikipedia generate-lists`, `sprat generate-lists` and `site build-db`. These commands work out the ambiguous names each time they run, so run this step only when you want to read the report.",
                    OutputPatterns = new[] {
                        new FlowOutputPattern { Root = "reports", Pattern = "common-name-ambiguous-*.md", Label = "Ambiguous names" },
                    },
                },
                new FlowStep {
                    Id = "refresh-caps",
                    Title = "Refresh capitalization rules (after editing caps.txt)",
                    Description = "Re-import rules/caps.txt into the Common names store so capitalization edits (including multi-word phrase rules like \"guinea pig\") take effect — without rebuilding the whole store.",
                    Commands = new[] { "common-names init --skip-taxa" },
                    InputSourceIds = new[] { "common-names" },
                    OutputSourceIds = new[] { "common-names" },
                    Optional = true,
                    Group = "3 \u00b7 Common names",
                    Note = "Needed only when rules/caps.txt was edited after `common-names init` last ran (the first button of \"Aggregate common names\"), because `wikipedia generate-lists` reads the capitalization rules from the Common names store, not from the file. `common-names init --skip-taxa` imports only the capitalization rules, takes a few seconds, and is safe to run again. The other rule files (taxon-rules.yml, rules/rules-list.txt, wikipedia-lists.yml, list-presets.yml, taxa-groups.yml) are read from disk each time `wikipedia generate-lists` runs: after editing one, run \"Generate Wikipedia lists + charts\" again.",
                },
                new FlowStep {
                    Id = "generate",
                    Title = "Generate Wikipedia lists + charts",
                    Description = "Apply YAML rules and Mustache templates to produce final wikitext output.",
                    Commands = new[] { "wikipedia generate-lists", "wikipedia generate-charts" },
                    InputSourceIds = new[] { "iucn-main", "wikipedia-cache", "common-names", "col-sqlite" },
                    OutputSourceIds = Array.Empty<string>(),
                    Group = "4 \u00b7 Generate",
                    Note = "The rule files (rules/wikipedia-lists.yml, rules/chart-groups.yml, rules/rules-list.txt, taxon-rules.yml) and the templates under rules/wikipedia/templates/ are read from disk on every run, so an edit to them takes effect on the next run. After editing rules/caps.txt, run \"Refresh capitalization rules (after editing caps.txt)\" first. Common names come from the Common names store. When two or more taxa of the same kingdom in the store have the same common name, `wikipedia generate-lists` uses the name for at most one of those taxa: the taxon that has the name from the highest-priority source. The sources, highest priority first, are Wikipedia article title, IUCN main name, Wikipedia taxobox, Wikidata label, other IUCN names, other Wikidata names and Catalogue of Life. When two or more taxa have the name as their IUCN main name, a taxon that also has it from its Wikipedia taxobox takes priority, and after that a taxon that also has it as its Wikidata label. When one Wikipedia article covers two or more of the taxa (for example a species that IUCN has split), the article title does not decide between them: the one that has the name as its IUCN main name takes priority. If two or more taxa still have equal priority, the name is skipped for all of them, except that a species takes priority over its own subspecies, varieties and subpopulations. Each of the other taxa that have the name is shown with its next common name, or with only its scientific name if all of its common names are skipped. The lists try each taxon's own common names in a different order: Wikipedia article title, Wikipedia taxobox, Wikidata label, IUCN main name, other IUCN names, other Wikidata names, Catalogue of Life. The lists also use that order to decide which taxon the name is used for when the only taxa that have the name are a species and its own subspecies, varieties and subpopulations. In that case, if the species and one of its subspecies, varieties or subpopulations have equal priority, the name is used for the species. A common name set for a taxon in rules/rules-list.txt is always used. `wikipedia generate-lists` works out these ambiguous names each time it runs, and \"List ambiguous common names\" in group 3 writes the ambiguous names to a report that shows which taxon each name is used for.",
                    OutputPatterns = new[] {
                        new FlowOutputPattern { Root = "wikipedia-output", Pattern = "*.wikitext", Label = "Lists" },
                        new FlowOutputPattern { Root = "wikipedia-output", Pattern = "*.tab",      Label = "Chart data" },
                        new FlowOutputPattern { Root = "wikipedia-output", Pattern = "*.chart",    Label = "Chart def" },
                    },
                },

                // -------- Maintenance (only when needed) --------
                new FlowStep {
                    Id = "wiki-retry-failed",
                    Title = "Retry failed downloads",
                    Description = "Try again to download the Wikipedia pages and Wikidata items whose last download failed.",
                    Commands = new[] { "wikipedia fetch-pages --failed-only", "wikidata cache-entities --failed-only" },
                    InputSourceIds = new[] { "wikipedia-cache", "wikidata-cache" },
                    OutputSourceIds = new[] { "wikipedia-cache", "wikidata-cache" },
                    Section = FlowSection.Maintenance,
                    Probe = FlowStepProbes.WikiRetryFailed,
                    Note = "Without --failed-only, `wikipedia fetch-pages` retries failed downloads only after every queued title that was never tried, and the Wikipedia titles queue can hold hundreds of thousands of titles, so an ordinary run takes days to reach the failed downloads. With --failed-only, a run retries only the failed downloads: the first button in the Wikipedia cache, the second in the Wikidata cache. A page recorded as missing is a different thing: English Wikipedia has no article under that title, and re-running will not change that.",
                },
                new FlowStep {
                    Id = "wikipedia-prune-queue",
                    Title = "Remove titles that cannot be articles",
                    Description = "Remove queued Wikipedia titles that include a taxonomic authority or a nomenclatural note, such as `Eumeces schneideri (Daudin, 1802) [orth. error]`. No Wikipedia article has a title like that.",
                    Commands = new[] { "wikipedia prune-queue", "wikipedia prune-queue --apply" },
                    InputSourceIds = new[] { "wikipedia-cache" },
                    OutputSourceIds = new[] { "wikipedia-cache" },
                    Optional = true,
                    Section = FlowSection.Maintenance,
                    Note = "`wikipedia update` already runs `wikipedia prune-queue --apply` before it matches taxa to articles. Run this step on its own before running `wikipedia fetch-pages` directly: the first button reports how many titles it would remove, with examples, and the second removes them. Older versions of `wikipedia match-taxa` queued IUCN synonyms with the authority and note attached (73,144 of 190,212 queued titles in August 2026). Downloaded pages and existing matches are unchanged, and the next `wikipedia match-taxa` run tries again for any taxon that was waiting on a removed title.",
                },
                new FlowStep {
                    Id = "wiki-refresh",
                    Title = "Re-download old copies",
                    Description = "Re-download Wikipedia pages and Wikidata items that were downloaded long ago. This is the lowest-priority step: lists can be generated from the old copies.",
                    Commands = new[] {
                        "wikipedia fetch-pages --refresh-only --refresh-days 365",
                        "wikidata cache-entities --refresh-only --max-age-hours 8760",
                        "wikidata seed-taxa --reset-cursor",
                    },
                    InputSourceIds = new[] { "wikipedia-cache", "wikidata-cache" },
                    OutputSourceIds = new[] { "wikipedia-cache", "wikidata-cache" },
                    Optional = true,
                    Section = FlowSection.Maintenance,
                    Probe = FlowStepProbes.WikiRefresh,
                    Note = "Re-downloading every cached Wikipedia page and Wikidata item takes days, so run this step only when `wikipedia update --include-rest` has nothing left to do. The first two buttons re-download only cached copies older than the age in their options (--refresh-days, --max-age-hours); --refresh-only keeps them from also downloading queued titles and items that were never downloaded. The third button, `wikidata seed-taxa --reset-cursor`, restarts the sweep in \"Find Wikidata items for IUCN taxa\" from the first Q-number, to find items that gained P627 or P141 after the sweep had passed them.",
                },
                new FlowStep {
                    Id = "wikidata-rebuild-indexes",
                    Title = "Rebuild Wikidata lookup indexes",
                    Description = "Recompute the normalised taxon-name index from cached entity JSON. The cache-entities command builds this index automatically during download, so only run this when the index is suspected stale.",
                    Commands = new[] { "wikidata rebuild-indexes" },
                    InputSourceIds = new[] { "wikidata-cache" },
                    OutputSourceIds = new[] { "wikidata-cache" },
                    Section = FlowSection.Maintenance,
                    Note = "Without --force, `wikidata rebuild-indexes` adds missing entries to the name index; with --force, it deletes the name index and rebuilds it from the downloaded items. --include-p141 also extracts P141 statements and their references, but only if none have been extracted yet; `wikidata cache-entities` already extracts them as it downloads, so on most caches --include-p141 needs --force, which re-extracts them all.",
                },
                new FlowStep {
                    Id = "wikidata-reset",
                    Title = "Reset Wikidata cache",
                    Description = "Delete all downloaded item data in the Wikidata cache and everything extracted from it: the P627 ids, the P141 statuses, the taxon names and the name index. The Wikidata download queue and the links between taxa and items made by `wikidata backfill-iucn` are kept. Downloading every item again with `wikidata cache-entities` takes days.",
                    Commands = new[] { "wikidata reset-cache" },
                    InputSourceIds = Array.Empty<string>(),
                    OutputSourceIds = new[] { "wikidata-cache" },
                    Section = FlowSection.Maintenance,
                },
            },
            Templates = new[] {
                new FlowResource { Label = "Lists config",   Root = "rules", Path = "wikipedia-lists.yml",  Kind = "yaml" },
                new FlowResource { Label = "List presets",   Root = "rules", Path = "list-presets.yml",      Kind = "yaml" },
                new FlowResource { Label = "Taxa groups",    Root = "rules", Path = "taxa-groups.yml",       Kind = "yaml" },
                new FlowResource { Label = "Chart groups",   Root = "rules", Path = "chart-groups.yml",      Kind = "yaml" },
                new FlowResource { Label = "Taxon rules",    Root = "rules", Path = "taxon-rules.yml",       Kind = "yaml" },
                new FlowResource { Label = "Orders and families for NOT ASSIGNED", Root = "rules", Path = "iucn-not-assigned.yml", Kind = "yaml" },
                new FlowResource { Label = "Rule list (legacy)", Root = "rules", Path = "rules-list.txt",   Kind = "template" },
                new FlowResource { Label = "Caps rules",     Root = "rules", Path = "caps.txt",              Kind = "template" },
                new FlowResource { Label = "Templates dir",  Root = "rules", Path = "wikipedia/templates",   Kind = "directory" },
            },
            Outputs = new[] {
                new FlowResource { Label = "Wikipedia output", Root = "wikipedia-output", Path = "",  Kind = "directory",
                    Description = "Generated wikitext lists and chart files." },
            },
        },

        // ---------------------------------------------------------------
        // Australia (SPRAT): a self-contained pipeline — download and import the EPBC
        // report CSV, then generate the "rare and threatened <group> of Australia"
        // lists. Independent of the IUCN dataset (SPRAT carries its own IUCN
        // status column); the common-names hub is an optional enrichment.
        // ---------------------------------------------------------------
        new FlowDefinition {
            Id = "sprat-australia",
            Title = "Australian threatened-species lists (SPRAT)",
            Description = "Import the Australian Government's SPRAT (Species Profile and Threats Database) report and generate \"List of rare and threatened <group> of Australia\" wikitext pages. A taxon in the SPRAT report is in a list when SPRAT gives it a Critically Endangered, Endangered, Vulnerable, Near Threatened or Rare status under the EPBC Act, the IUCN Red List or one of the eight state and territory acts, and each entry shows its status under every one of those systems. The SPRAT report has its own IUCN status column, so this workflow does not need the IUCN import.",
            Steps = new[] {
                new FlowStep {
                    Id = "sprat-download",
                    Title = "Download the SPRAT report CSV",
                    Description = "Saves the latest SPRAT report CSV, with every column, in the folder of the file set in Datasets:SPRAT_csv.",
                    Commands = new[] { "sprat download" },
                    OutputSourceIds = new[] { "sprat-input" },
                    Note = "`sprat download` saves the SPRAT report CSV in the same folder as the file set in Datasets:SPRAT_csv, or in --output-dir. You update paths.ini yourself: the output shows any SPRAT_csv= line to set and whether to run `sprat import --force`. The SPRAT site may refuse the download; if it does, try --user-agent with your own browser's user agent, or download the report by hand.",
                    GuideTitle = "Download the report by hand",
                    GuideSteps = new[] {
                        "Open https://environment.gov.au/sprat-public/action/report",
                        "Set Report Type to CSV.",
                        "Click Select ALL in every group.",
                        "Click Generate Report.",
                        "Set Datasets:SPRAT_csv in paths.ini to the downloaded file.",
                    },
                },
                new FlowStep {
                    Id = "sprat-import",
                    Title = "Import the SPRAT report CSV",
                    Description = "Load the SPRAT \"Select All\" report CSV (EPBC + state/territory + IUCN statuses, taxonomy, presence) into a local SQLite database.",
                    Commands = new[] { "sprat import" },
                    InputSourceIds = new[] { "sprat-input" },
                    OutputSourceIds = new[] { "sprat-sqlite" },
                    Note = "Set Datasets:SPRAT_csv in paths.ini to the SPRAT report CSV: the one `sprat download` saved (its output shows the exact line), or one downloaded by hand from environment.gov.au/sprat-public (click Select ALL in every group). `sprat import` skips a database that already holds a finished import; to import a new report, tick --force under Options, which rebuilds the SPRAT (EPBC) database from the new CSV.",
                },
                new FlowStep {
                    Id = "sprat-generate",
                    Title = "Generate the Australia lists",
                    Description = "Produce one \"List of rare and threatened <group> of Australia\" wikitext page per major taxonomic group (mammals, birds, reptiles, amphibians, fish, invertebrates; dicots, monocots, ferns/conifers/allies).",
                    Commands = new[] { "sprat generate-lists" },
                    InputSourceIds = new[] { "sprat-sqlite", "common-names", "wikipedia-cache" },
                    OutputSourceIds = Array.Empty<string>(),
                    Note = "Only the SPRAT (EPBC) database is required. With the Common names store, entries use the store's common names, capitalized by the rules in rules/caps.txt, and link to the taxon's Wikipedia article when the store has its title; other entries link to the scientific name, which may be a redlink. With the IUCN Red List database, each taxon found in it gets an {{IUCN status}} template that cites its Global assessment; other taxa show only the IUCN category listed in SPRAT. The lists are written to australia/ inside Datastore:wikipedia_output_dir.",
                },
            },
            Outputs = new[] {
                new FlowResource { Label = "Australia lists", Root = "wikipedia-output", Path = "australia", Kind = "directory",
                    Description = "Generated \"List of rare and threatened <group> of Australia\" wikitext files." },
            },
        },

        // ---------------------------------------------------------------
        // Wikidata IUCN statuses: bring P141 on Wikidata taxon items up to the
        // latest IUCN release, citing the release and each assessment. Dry run
        // only for now; the Wikidata-side steps (coordination, the release item,
        // proposals, the bot request) are done by hand on Wikidata.
        // ---------------------------------------------------------------
        new FlowDefinition {
            Id = "wikidata-iucn-status",
            Title = "Update IUCN statuses on Wikidata",
            Description = "Plan updates to the IUCN conservation status (P141) of Wikidata species and subspecies items from the latest Red List release, each status cited to the release and to its own assessment. Dry run only: nothing on this page edits Wikidata, and the steps on Wikidata itself are done by hand.",
            Steps = new[] {
                // ===== 1 · Local data =====
                new FlowStep {
                    Id = "iucn-api-dataset",
                    Title = "Build or update the IUCN API dataset",
                    Description = "The dry run reads each taxon's latest global assessment, with its citation and assessors, from the IUCN API cache. The same step as in the Import IUCN data workflow.",
                    Commands = new[] { "iucn api cache-all --full", "iucn api cache-all --full --status" },
                    OutputSourceIds = new[] { "iucn-api-cache" },
                    Probe = FlowStepProbes.IucnApiUpdateAll,
                    Group = "1 · Local data",
                },
                new FlowStep {
                    Id = "wikidata-links",
                    Title = "Update the Wikidata and Wikipedia caches",
                    Description = "Finds the Wikidata item for each IUCN taxon: by the IUCN taxon id (P627) already on the item, or by searching for its name. The same step as in the Wikipedia reports pipeline.",
                    Commands = new[] { "wikipedia update", "wikipedia update --status" },
                    OutputSourceIds = new[] { "wikidata-cache" },
                    Probe = FlowStepProbes.WikiUpdateAll,
                    Group = "1 · Local data",
                },
                new FlowStep {
                    Id = "wikidata-refresh-items",
                    Title = "Download fresh copies of the linked items",
                    Description = "Re-download the Wikidata items last downloaded more than 30 days ago, so the plan is built on each item's current revision.",
                    Commands = new[] { "wikidata cache-entities --refresh-only --max-age-hours 720" },
                    InputSourceIds = new[] { "wikidata-cache" },
                    OutputSourceIds = new[] { "wikidata-cache" },
                    Probe = WikidataIucnProbes.ItemsFresh,
                    Group = "1 · Local data",
                    Note = "This step's status line comes from the last dry run (3 · Dry run), because only a dry run reads the linked items, and a dry run with --limit reads only some of them. The line stays empty until the first dry run. Once sending edits is built, each edit will be sent with the item revision it was planned on, and Wikidata refuses an edit when the item has changed since that revision.",
                },
                new FlowStep {
                    Id = "wikidata-assessment-items",
                    Title = "Look up assessment items already on Wikidata",
                    Description = "Finds the items Wikidata already has for individual IUCN assessments, so the plan cites them instead of proposing duplicates.",
                    Commands = new[] { "wikidata iucn-assessment-items", "wikidata iucn-assessment-items --status" },
                    InputSourceIds = new[] { "wikidata-cache" },
                    Probe = WikidataIucnProbes.AssessmentItems,
                    Group = "1 · Local data",
                },

                // ===== 2 · On Wikidata, by hand =====
                new FlowStep {
                    Id = "wikidata-coordinate",
                    Title = "Contact the IUCN Updater Bot operator (manual)",
                    Description = "Someone else is building a bot for the same job. Talk to them before asking for approval of a second one.",
                    Group = "2 · On Wikidata, by hand",
                    Note = "Nikola Tulechki announced IUCN Updater Bot on Property talk:P141 on 20 July 2026; the account was registered on 4 August 2026 and had no bot approval when checked on 13 September 2026.",
                    GuideTitle = "What to raise",
                    GuideSteps = new[] {
                        "Post on Property talk:P141 or on the operator's talk page.",
                        "Offer the dry run's report and its confidence tiers.",
                        "Ask which rank convention they plan for a changed status: a new preferred-rank statement with the old one kept at normal rank (MatSuBot, 2025), or the value replaced in place (SuccuBot, 2013 to 2023).",
                        "Ask whether they plan to cite each individual assessment as well as the release.",
                    },
                },
                new FlowStep {
                    Id = "wikidata-edition-item",
                    Title = "Create the item for the 2026.1 release (manual)",
                    Description = "Every status edit cites the release through its item. Wikidata has release items up to 2025.2 (Q136547248) and none for 2026.1 yet.",
                    Probe = WikidataIucnProbes.EditionItem,
                    Group = "2 · On Wikidata, by hand",
                    Note = "Once the item exists, put its Q-id in edition_item in rules/wikidata/iucn-status.yml and run the dry run again.",
                    GuideTitle = "Statements to copy from the 2025.2 item (Q136547248)",
                    GuideSteps = new[] {
                        "label and title (P1476): The IUCN Red List of Threatened Species, then the release written with a dot (for example 2026.1)",
                        "instance of (P31): version, edition or translation (Q3331189)",
                        "edition or translation of (P629): IUCN Red List (Q32059)",
                        "publication date (P577): the release date",
                        "follows (P155): the item of the release before (Q136547248 for 2026.1), and add followed by (P156) = the new item to that earlier item",
                        "language of work or name (P407): English (Q1860)",
                    },
                },
                new FlowStep {
                    Id = "wikidata-assessment-model",
                    Title = "Propose how assessment items are modelled (manual)",
                    Description = "Citing each assessment means creating about 170,000 items. Agree their class, label and statements with WikiProject Taxonomy first.",
                    Group = "2 · On Wikidata, by hand",
                    Note = "The ~6,600 assessment items already on Wikidata are mostly scholarly-article items labelled \"Species: Authors\", with the authors only in the label. The model this dry run proposes is assessment_item in rules/wikidata/iucn-status.yml; the dry run writes sample items built from it (the Sample assessment items file).",
                },
                new FlowStep {
                    Id = "wikidata-assessment-id-property",
                    Title = "Propose a property for the IUCN assessment id (manual)",
                    Description = "Wikidata has a property for the IUCN taxon id (P627) but none for the assessment id. Until there is one, each planned P141 statement cites the release with a reference that also gives the assessment page URL as reference URL (P854), and that URL contains the assessment id.",
                    Optional = true,
                    Group = "2 · On Wikidata, by hand",
                },

                // ===== 3 · Dry run =====
                new FlowStep {
                    Id = "wikidata-iucn-plan",
                    Title = "Plan the status updates (dry run)",
                    Description = "Match each assessed taxon to its item, rate how sure the match is (tiers A to D), and plan the changes in both rank variants. Writes a report, a CSV of every pair, sample edits and sample assessment items.",
                    Commands = new[] { "wikidata iucn-status-plan", "wikidata iucn-status-plan --limit 2000" },
                    InputSourceIds = new[] { "iucn-api-cache", "wikidata-cache" },
                    Probe = WikidataIucnProbes.Plan,
                    Group = "3 · Dry run",
                    OutputPatterns = new[] {
                        new FlowOutputPattern { Root = "reports", Pattern = "wikidata-iucn-status-*.md", Label = "Report" },
                        new FlowOutputPattern { Root = "reports", Pattern = "wikidata-iucn-status-*.csv", Label = "Every pair (CSV)" },
                        new FlowOutputPattern { Root = "reports", Pattern = "wikidata-iucn-status-*-sample-edits.jsonl", Label = "Sample edits" },
                        new FlowOutputPattern { Root = "reports", Pattern = "wikidata-iucn-status-*-sample-assessment-items.jsonl", Label = "Sample assessment items" },
                    },
                    Note = "Tiers A and B would be edited. Tiers C and D need a person to confirm the match first. The second button stops after 2,000 linked items for a quick look; the stored plan and report are then partial.",
                },
                new FlowStep {
                    Id = "wikidata-iucn-review",
                    Title = "Review the uncertain matches (manual)",
                    Description = "Check the tier C and D pairs in the CSV: items found by name search, synonym or label, and conflicting or duplicated IUCN ids. There is no review tool yet, and nothing records review decisions yet.",
                    Group = "3 · Dry run",
                },

                // ===== 4 · Editing (not built) =====
                new FlowStep {
                    Id = "wikidata-bot-request",
                    Title = "Request bot approval (manual)",
                    Description = "Open a request on Wikidata:Requests for permissions/Bot before any test edits.",
                    Group = "4 · Editing (not built yet)",
                    Note = "Raise the IUCN Red List terms of use in the bot request. It has been an open question since 2013 whether those terms allow Red List data to be added to Wikidata under CC0.",
                },
            },
            Outputs = new[] {
                new FlowResource { Label = "Dry run settings", Root = "rules", Path = "wikidata/iucn-status.yml", Kind = "yaml",
                    Description = "The release item, the rank variants to plan, and how a new assessment item is modelled." },
            },
        },

        // ---------------------------------------------------------------
        // Public species site: the inputs (the same steps as in the other
        // flows, with their lights), the DOI sources, the site database, the
        // citation check, and the deploy script run by hand. The lights of
        // the site's own steps compare the site database with its inputs
        // (PublicSiteProbes).
        // ---------------------------------------------------------------
        new FlowDefinition {
            Id = "public-site",
            Title = "Update the public species site",
            Description = "Build the database of the public species site (Pengo Wray's Species Check) and upload it to the server. `site build-db` reads the IUCN data, the caches and the other databases as they are when it runs, so after a new Red List release, update them first (1 · Inputs). Each input step is the same step as in the Import IUCN data workflow or the Wikipedia reports pipeline. The SPRAT (EPBC) database changes rarely; the Australian threatened-species lists (SPRAT) workflow updates it.",
            Steps = new[] {
                // ===== 1 · Inputs: the same steps as in the other flows, for their lights =====
                new FlowStep {
                    Id = "site-iucn-import",
                    Title = "Import the IUCN CSV release",
                    Description = "The site's taxa and latest assessments come from the IUCN Red List database.",
                    Commands = new[] { "iucn import" },
                    InputSourceIds = new[] { "iucn-csv-input" },
                    OutputSourceIds = new[] { "iucn-main" },
                    Probe = FlowStepProbes.IucnCsvImport,
                    Group = "1 · Inputs",
                    Note = "The Import IUCN data workflow has the guide to downloading a new release, and the step that points paths.ini at the new database. `site build-db` reads the database that [Datastore] IUCN_sqlite_from_cvs in paths.ini points at.",
                },
                new FlowStep {
                    Id = "site-api-dataset",
                    Title = "Build or update the IUCN API dataset",
                    Description = "The site's past assessments and its citations come from the IUCN API cache.",
                    Commands = new[] { "iucn api cache-all --full", "iucn api cache-all --full --status" },
                    InputSourceIds = new[] { "iucn-main" },
                    OutputSourceIds = new[] { "iucn-api-cache" },
                    Probe = FlowStepProbes.IucnApiUpdateAll,
                    Group = "1 · Inputs",
                    Note = "After a new Red List release, start a refresh first (\"Start a refresh of the API data\" in the Import IUCN data workflow), then run this step until the refresh is finished.",
                },
                new FlowStep {
                    Id = "site-wiki-update",
                    Title = "Update the Wikidata and Wikipedia caches",
                    Description = "The site's Wikidata items and English Wikipedia article titles come from these caches.",
                    Commands = new[] { "wikipedia update", "wikipedia update --status" },
                    InputSourceIds = new[] { "iucn-main" },
                    OutputSourceIds = new[] { "wikidata-cache", "wikipedia-cache" },
                    Probe = FlowStepProbes.WikiUpdateAll,
                    Group = "1 · Inputs",
                },
                new FlowStep {
                    Id = "site-wikidata-assessment-items",
                    Title = "Find the Wikidata items of assessments",
                    Description = "The site's {{cite Q}} wikitext and its QuickStatements batches use the Wikidata items of individual assessments, which this step looks up and stores in the Wikidata cache.",
                    Commands = new[] { "wikidata iucn-assessment-items" },
                    InputSourceIds = new[] { "wikidata-cache" },
                    OutputSourceIds = new[] { "wikidata-cache" },
                    Group = "1 · Inputs",
                    Note = "Run it after updating the caches. If someone creates an assessment's item on Wikidata after this step last ran, the site still offers QuickStatements commands that create an item for that assessment, which would make a duplicate, until this step and then `site build-db` run again. It only reads from Wikidata.",
                },
                new FlowStep {
                    Id = "site-wikidata-synonyms",
                    Title = "Download the Wikidata synonym items",
                    Description = "The values of a taxon item's taxon synonym (P1420) statements are other items, the synonym items, and the site lists the scientific names of those items. `wikidata queue-synonyms` queues the synonym items that are not in the Wikidata cache, and `wikidata cache-entities` downloads them.",
                    Commands = new[] { "wikidata queue-synonyms", "wikidata cache-entities" },
                    InputSourceIds = new[] { "wikidata-cache" },
                    OutputSourceIds = new[] { "wikidata-cache" },
                    Group = "1 · Inputs",
                    Note = "Run it after updating the caches. Queueing reads every downloaded item (about a minute); downloading takes about a second per item, so the first run (about 8,300 items in October 2026) takes over two hours.",
                },
                new FlowStep {
                    Id = "site-wikidata-sweep",
                    Title = "Download the Wikidata taxon list",
                    Description = "The group pages' lists can include species that are on Wikidata but not on the IUCN Red List. `wikidata sweep-taxa` downloads the taxon name, rank, parent taxon, Catalogue of Life ID, IUCN taxon ID, English Wikipedia article and English label of every Wikidata taxon item (about 4 million) from the QLever Wikidata endpoint into the Wikidata cache.",
                    Commands = new[] { "wikidata sweep-taxa --refresh-days 30" },
                    OutputSourceIds = new[] { "wikidata-cache" },
                    Probe = PublicSiteProbes.WikidataSweep,
                    Group = "1 · Inputs",
                    Note = "A full pass takes about 10 minutes. The button does nothing when the last pass finished in the last 30 days; --restart under Options starts a new pass anyway. A stopped pass carries on from the last item stored.",
                },
                new FlowStep {
                    Id = "site-common-names",
                    Title = "Add new taxa and their common names",
                    Description = "The site's English names come from the Common names store. `common-names init` (first button) adds the taxa of the IUCN release to the store, and `common-names aggregate` (second button) reads their names from IUCN, Wikidata, Wikipedia and the Catalogue of Life.",
                    Commands = new[] { "common-names init", "common-names aggregate" },
                    InputSourceIds = new[] { "iucn-main" },
                    OutputSourceIds = new[] { "common-names" },
                    Group = "1 · Inputs",
                    Note = "Run both after a new IUCN release and after updating the caches. `common-names aggregate` skips taxa that are not in the store, so a new release's taxa get no English name until `common-names init` has run. Neither command downloads anything.",
                },
                new FlowStep {
                    Id = "site-col-placement",
                    Title = "Build the CoL placement",
                    Description = "The site's Catalogue of Life ids come from the CoL placement, which covers the species of the IUCN release it was built from.",
                    Commands = new[] { "col build-placement" },
                    InputSourceIds = new[] { "iucn-main", "col-sqlite" },
                    Probe = FlowStepProbes.ColPlacement,
                    Group = "1 · Inputs",
                },

                // ===== 2 · Build the site database =====
                new FlowStep {
                    Id = "site-gbif-download",
                    Title = "Download GBIF's copy of the IUCN checklist",
                    Description = "`iucn gbif-download` downloads the IUCN Red List checklist that IUCN publishes on GBIF (CC BY 4.0) into the folder set in Datasets:GBIF_IUCN_dir. Most of the site's DOIs come from it: for nearly every globally assessed species, the checklist includes the citation of the latest global assessment with its DOI.",
                    Commands = new[] { "iucn gbif-download" },
                    OutputSourceIds = new[] { "gbif-checklist" },
                    Probe = PublicSiteProbes.Gbif,
                    Group = "2 · Build the site database",
                    Note = "The download is about 21 MB. The command keeps the new zip only when it differs from the newest checklist zip already in the folder, and `site build-db` reads the newest zip. The status line under the step title shows which Red List release the newest zip is from, and whether the IUCN Red List database holds the same release.",
                },
                new FlowStep {
                    Id = "site-gbif-backbone",
                    Title = "Download the GBIF Backbone Taxonomy",
                    Description = "`gbif backbone-download` downloads the GBIF Backbone Taxonomy (CC BY 4.0) into the folder set in Datasets:GBIF_backbone_dir. `site build-db` adds its common names, in English and other languages, and its synonyms to the site, credited to GBIF and to the GBIF dataset each name comes from.",
                    Commands = new[] { "gbif backbone-download" },
                    OutputSourceIds = new[] { "gbif-backbone" },
                    Probe = PublicSiteProbes.GbifBackbone,
                    Group = "2 · Build the site database",
                    Note = "The download is about 930 MB. GBIF has not changed the file since 28 August 2023 (checked November 2026). Before downloading, the command asks the server for the file's date and size, and downloads nothing when the newest zip in the folder has the same date and the same size. `--force` under Options downloads it again anyway.",
                },
                new FlowStep {
                    Id = "site-resolve-dois",
                    Title = "Find missing DOIs",
                    Description = "`iucn resolve-dois` finds DOIs for assessments that have no DOI from IUCN (its citation text or the CSV export's DOI list), the GBIF checklist or Wikidata. It looks each assessment up in Crossref's list of IUCN DOIs, and for recent assessments that are not in that list, it checks likely DOIs at doi.org. It saves the results in the DOI cache (Datastore:IUCN_doi_cache_sqlite), which `site build-db` reads.",
                    Commands = new[] { "iucn resolve-dois", "iucn resolve-dois --scope latest-regional", "iucn resolve-dois --status" },
                    // The GBIF checklist is read when it is there, so it is not an input: a missing
                    // input blocks the step.
                    InputSourceIds = new[] { "iucn-main", "iucn-api-cache" },
                    OutputSourceIds = new[] { "iucn-doi-cache" },
                    Probe = PublicSiteProbes.Dois,
                    Group = "2 · Build the site database",
                    Note = "Each run skips the assessments already in the DOI cache. The status line under this step's title counts latest global assessments only, the default --scope. --scope under Options also takes latest-regional, all-latest or history, and `site build-db` uses the DOIs found in every scope. After a new Red List release, run `iucn resolve-dois --refresh-crossref`, so that Crossref's list includes the new release's DOIs, then `iucn resolve-dois --scope latest-regional`. Without --refresh-crossref, a run downloads Crossref's list again (about 260 requests, 3 minutes) only when the cached copy is more than 7 days old. `iucn resolve-dois --status` prints the counts for a scope and sends no requests.",
                },
                new FlowStep {
                    Id = "site-group-titles",
                    Title = "Download the Wikipedia pages of the groups",
                    Description = "`wikipedia fetch-group-titles` downloads the English Wikipedia page for the name of each group on the site (kingdom to genus, with the Catalogue of Life groups between them), and the redirects to each article it reaches, into the Wikipedia cache. `site build-db` stores the article titles and redirects as other names of the groups, so that searching the site for \"fruit bat\" finds family Pteropodidae (\"Fruit bat\" redirects to \"Megabat\", whose taxobox is Pteropodidae).",
                    Commands = new[] { "wikipedia fetch-group-titles", "wikipedia fetch-group-titles --status" },
                    InputSourceIds = new[] { "iucn-main" },
                    OutputSourceIds = new[] { "wikipedia-cache" },
                    Probe = PublicSiteProbes.GroupTitles,
                    Group = "2 · Build the site database",
                    Note = "It asks for 50 titles per request: families and above first, then subfamilies and tribes, then genera. Each run asks only for what is not downloaded yet, so a stopped run carries on where it left off. The first full run (about 33,000 names in October 2026) took under an hour. Names that are not in the list of all English Wikipedia titles (`wikipedia titles-dump`) are not asked for. `--refresh-days` under Options also downloads again the pages and redirect lists older than that.",
                },
                new FlowStep {
                    Id = "site-classifications",
                    Title = "Download the classifications of English Wikipedia and Wikispecies",
                    Description = "These classifications are columns of the \"Classification\" table on the species page, which compares the taxon's classification in each source. `wikipedia fetch-taxonomy-templates` downloads the taxonomy templates (Template:Taxonomy/Felis) that the taxoboxes of downloaded articles start from, and every template above them, into the Wikipedia cache. `wikispecies fetch` downloads the Wikispecies page of each IUCN taxon and the taxonavigation templates above it into the Wikispecies cache (Datastore:wikispecies_cache_sqlite, else wikispecies_cache.sqlite in the datastore folder).",
                    Commands = new[] { "wikipedia fetch-taxonomy-templates", "wikispecies fetch", "wikispecies fetch --status" },
                    InputSourceIds = new[] { "iucn-main" },
                    OutputSourceIds = new[] { "wikipedia-cache", "wikispecies-cache" },
                    Group = "2 · Build the site database",
                    Note = "Both ask for 50 titles per request and only for pages not downloaded yet, so a stopped run carries on where it left off. Each round finds the templates above the ones the last round downloaded. The first full `wikispecies fetch` (about 189,000 IUCN names, October 2026) takes about 2 hours. `--refresh-days` under Options also downloads again the pages older than that.",
                },
                new FlowStep {
                    Id = "site-other-classifications",
                    Title = "Download the classifications of checklists and other databases",
                    Description = "These classifications are columns of the \"Classification\" table on the species page, which compares the taxon's classification in each source. `checklists import` stores the groups above each species of the Mammal Diversity Database, the Reptile Database and AmphibiaWeb in the checklists store (with their names and subspecies). `classifications import` downloads AviList, the IOC World Bird List (15.2, the last version), ITIS, Plants of the World Online and WoRMS (the last four from ChecklistBank) into the classifications store (Datastore:classifications_sqlite, else classifications.sqlite in the datastore folder).",
                    Commands = new[] {
                        "checklists import --source mdd", "checklists import --source reptiledb", "checklists import --source amphibiaweb",
                        "classifications import --source all", "classifications status",
                    },
                    OutputSourceIds = new[] { "checklists", "classifications" },
                    Group = "2 · Build the site database",
                    Note = "Each import downloads its file only when the folder does not have it yet; --download under Options downloads it again. The WoRMS archive is about 350 MB and Plants of the World Online about 130 MB; each source imports in under 30 seconds. AviList's address names its version: when a new version comes out, change it in ClassificationSources.cs.",
                },
                new FlowStep {
                    Id = "site-natureserve",
                    Title = "Download NatureServe conservation statuses",
                    Description = "`statuses natureserve-fetch` downloads the NatureServe global rank (G rank), the national and state, province and territory ranks in the United States and Canada, and the US Endangered Species Act, COSEWIC and SARA statuses of every species, subspecies, variety and population on NatureServe Explorer (about 113,500 records, CC BY 4.0) into the status lists store (Datastore:status_lists_sqlite, else status_lists.sqlite in the datastore folder). It stores no descriptions or comments.",
                    Commands = new[] { $"statuses natureserve-fetch --refresh-days {PublicSiteProbes.StatusListsRefreshDays}", "statuses natureserve-fetch --status" },
                    OutputSourceIds = new[] { "status-lists" },
                    Probe = PublicSiteProbes.NatureServe,
                    Group = "2 · Build the site database",
                    Note = "A full download is about 1,200 requests of 100 records each and took 11 minutes in October 2026. A stopped download carries on from the last page stored. The button does nothing when the last download finished in the last 30 days; after that, it downloads only the records NatureServe changed since the last download. --restart under Options starts a new full download.",
                },
                new FlowStep {
                    Id = "site-ecos",
                    Title = "Download the US Endangered Species Act list",
                    Description = "`statuses ecos-import` downloads the US Fish and Wildlife Service's list of the species, subspecies and populations listed under the US Endangered Species Act (ECOS; about 2,500 listings; public domain) and stores it in the status lists store, with every scientific name that the brackets in the list give: Papasula (=Sula) abbotti gives Papasula abbotti and Sula abbotti.",
                    Commands = new[] { "statuses ecos-import" },
                    OutputSourceIds = new[] { "status-lists" },
                    Probe = PublicSiteProbes.Ecos,
                    Group = "2 · Build the site database",
                    Note = "The download is about 800 KB. Each run keeps the downloaded file in the status-lists folder in the datastore folder, with the date in its name, and replaces all the stored ECOS listings with the new list.",
                },
                new FlowStep {
                    Id = "site-nztcs",
                    Title = "Download the New Zealand Threat Classification System statuses",
                    Description = "`statuses nztcs-import` downloads the current assessments of the New Zealand Threat Classification System database (nztcs.org.nz, Department of Conservation; about 16,000 assessments; CC BY 4.0) and the scientific names of their species records, and stores them in the status lists store.",
                    Commands = new[] { "statuses nztcs-import" },
                    OutputSourceIds = new[] { "status-lists" },
                    Probe = PublicSiteProbes.Nztcs,
                    Group = "2 · Build the site database",
                    Note = "The download is about 40 requests of 1,000 rows and takes under a minute. Each run keeps the downloaded rows in the status-lists folder in the datastore folder, with the date in the file name, and replaces all the stored NZTCS assessments.",
                },
                new FlowStep {
                    Id = "site-salve",
                    Title = "Download Brazil's national fauna assessments (SALVE)",
                    Description = "`statuses salve-import` downloads the current national assessments of Brazil's fauna from SALVE (salve.icmbio.gov.br, ICMBio; about 15,400 species and subspecies; public, with the source cited) and stores them in the status lists store.",
                    Commands = new[] { "statuses salve-import" },
                    OutputSourceIds = new[] { "status-lists" },
                    Probe = PublicSiteProbes.Salve,
                    Group = "2 · Build the site database",
                    Note = "The download is about 31 requests of 500 rows and takes about a minute. Each run keeps the downloaded rows in the status-lists folder in the datastore folder, with the date in the file name, and replaces all the stored SALVE assessments.",
                },
                new FlowStep {
                    Id = "site-jncc",
                    Title = "Download the UK conservation designations (JNCC)",
                    Description = "`statuses jncc-import` downloads JNCC's Conservation Designations for UK Taxa (one workbook, about 27,000 designations of 15,000 taxa; Open Government Licence v3.0): the Great Britain and England red lists, Birds of Conservation Concern, the wildlife laws of the UK and its countries and the priority species lists, and stores it in the status lists store.",
                    Commands = new[] { "statuses jncc-import" },
                    OutputSourceIds = new[] { "status-lists" },
                    Probe = PublicSiteProbes.Jncc,
                    Group = "2 · Build the site database",
                    Note = "The command reads the newest workbook link from JNCC's resource page (the file name has its date) and downloads it only when the status-lists folder does not have a file of that name. JNCC publishes a new workbook a few times a year.",
                },
                new FlowStep {
                    Id = "site-cites",
                    Title = "Download the CITES appendices",
                    Description = "`statuses cites-import` downloads the current CITES appendix listings of every taxon from the Checklist of CITES Species (checklist.cites.org, compiled by UNEP-WCMC; about 43,000 taxa) and stores them in the status lists store. The site may show them for non-commercial use, with the Checklist's citation.",
                    Commands = new[] { "statuses cites-import" },
                    OutputSourceIds = new[] { "status-lists" },
                    Probe = PublicSiteProbes.Cites,
                    Group = "2 · Build the site database",
                    Note = "The download is 44 requests of 1,000 taxa, one second apart, and took 14 minutes in October 2026. The listings change after each meeting of the CITES Conference of the Parties.",
                },
                new FlowStep {
                    Id = "site-red-lists",
                    Title = "Download the national red lists from GBIF",
                    Description = "`statuses red-lists-import` downloads the national and regional red lists listed in rules/status-lists/national-red-lists.yml (29 lists from 16 countries in October 2026, CC0, CC BY or CC BY-NC) from GBIF as Darwin Core archives and stores their statuses in the status lists store.",
                    Commands = new[] { "statuses red-lists-import", "statuses red-lists-import --status" },
                    OutputSourceIds = new[] { "status-lists" },
                    Probe = PublicSiteProbes.RedLists,
                    Group = "2 · Build the site database",
                    Note = "Each run asks GBIF's registry about every list and downloads an archive only when the list was published again; a run with nothing new takes under a minute. To add a list, add it to the YAML file.",
                },
                new FlowStep {
                    Id = "site-france",
                    Title = "Download France's statuses (BDC Statuts)",
                    Description = "`statuses france-import` downloads PatriNat's BDC Statuts and TAXREF (Licence Ouverte 2.0, as data.gouv.fr lists them) and stores France's national and regional red lists and protected species lists, with TAXREF's names and IUCN taxon ids, in the status lists store.",
                    Commands = new[] { "statuses france-import" },
                    OutputSourceIds = new[] { "status-lists" },
                    Probe = PublicSiteProbes.France,
                    Group = "2 · Build the site database",
                    Note = "MNHN's own sites have been down since July 2025, so the files come from PatriNat's temporary download page; when they move, give the new addresses with --bdc-url and --taxref-url. The two zip files are about 90 MB.",
                },
                new FlowStep {
                    Id = "site-japan",
                    Title = "Download Japan's Red List",
                    Description = "`statuses japan-import` downloads the Red List of Japan's Ministry of the Environment (Public Data License 1.0): the 5th Red List's CSV files for the groups it covers so far and the Red List 2020 PDF for the others, and stores about 5,800 taxa and threatened local populations in the status lists store.",
                    Commands = new[] { "statuses japan-import" },
                    OutputSourceIds = new[] { "status-lists" },
                    Probe = PublicSiteProbes.Japan,
                    Group = "2 · Build the site database",
                    Note = "Nine files, one request each. The Ministry is publishing the 5th Red List group by group; when a new group comes out, add its CSV file to JapanRedList.cs so it replaces that group's rows from the 2020 PDF.",
                },
                new FlowStep {
                    Id = "site-green-status",
                    Title = "Download the IUCN Green Status assessments",
                    Description = "`iucn api green-status` downloads all published IUCN Green Status of Species assessments from the IUCN Red List API and stores them in the IUCN API cache. `site build-db` reads the Green Status assessments from the IUCN API cache.",
                    Commands = new[] { "iucn api green-status", "iucn api green-status --status" },
                    OutputSourceIds = new[] { "iucn-api-cache" },
                    Probe = PublicSiteProbes.GreenStatus,
                    Group = "2 · Build the site database",
                    Note = "The download is one request to the IUCN Red List API, about 780 KB (182 assessments on 2026-10-08). Each run adds new assessments, updates the stored ones and deletes stored assessments that are not in the new download. Run this step before `site build-db`.",
                },
                new FlowStep {
                    Id = "site-summary-tables",
                    Title = "Download IUCN's tables of category changes and Possibly Extinct species",
                    Description = "`iucn summary-tables` downloads IUCN's summary statistics Table 7 (species changing Red List category, with the reason for each change) of every release since 2007, and Table 9 (Possibly Extinct and Possibly Extinct in the Wild species) of the releases from 2014-1 to 2020-2, reads their rows and stores them in the IUCN summary tables database. `site build-db` stores each reason with the first assessment that has the new category, and the species page shows it in the \"Reason for change\" column of the assessment history tables. The list of tables is rules/iucn-summary-tables.yml.",
                    Commands = new[] { "iucn summary-tables", "iucn summary-tables --status" },
                    OutputSourceIds = new[] { "iucn-summary-tables" },
                    Probe = PublicSiteProbes.SummaryTables,
                    Group = "2 · Build the site database",
                    Note = "The first run downloads 60 PDFs (about 25 MB) and reads them in about 10 seconds. Later runs download only tables they do not have, and look for the Table 7 of the next release under the file names IUCN has used. IUCN publishes each release's Table 7 on its summary statistics page, sometimes some days after the release.",
                },
                new FlowStep {
                    Id = "site-build-db",
                    Title = "Build the site database",
                    Description = "`site build-db` builds the site database (Datastore:site_sqlite) from the IUCN Red List database, the IUCN API cache, the GBIF checklist, the GBIF Backbone Taxonomy, the DOI cache, the Common names store, the Wikidata and Wikipedia caches, the CoL placement, the SPRAT (EPBC) database, the status lists store (NatureServe, ECOS, NZTCS and SALVE), the Green Status assessments in the IUCN API cache and the IUCN summary tables. It writes the new database to a separate file and replaces the old one only when the build finishes.",
                    Commands = new[] { "site build-db" },
                    // Only the required inputs: a missing input blocks the step, and the build
                    // leaves out the others (GBIF checklist, DOI cache, ...) when they are missing.
                    InputSourceIds = new[] { "iucn-main", "iucn-api-cache" },
                    OutputSourceIds = new[] { "site-sqlite" },
                    Probe = PublicSiteProbes.Build,
                    Group = "2 · Build the site database",
                    Note = "Only the IUCN Red List database and the IUCN API cache are required: the build leaves out any other input that is missing. For release 2026-1 the build takes about 65 seconds and writes about 450 MB. When the site database is older than its inputs, the status line under the step title names each input that changed after the build. --limit under Options builds a database of only the first N taxa. Unless you also set --output, that database replaces Datastore:site_sqlite, so build again without --limit before you deploy.",
                },
                new FlowStep {
                    Id = "site-check-citations",
                    Title = "Check the citations",
                    Description = "`site check-citations` parses IUCN's citation of every latest assessment in the IUCN API cache, as `site build-db` does, and compares the result with the {{cite iucn}} templates in the cached English Wikipedia articles. It writes a Markdown report and changes no data.",
                    Commands = new[] { "site check-citations" },
                    InputSourceIds = new[] { "iucn-api-cache" },
                    Optional = true,
                    Group = "2 · Build the site database",
                    Note = "The report lists the citations that could not be parsed and each kind of difference from the {{cite iucn}} templates on Wikipedia. It compares with the local Wikipedia cache, not live Wikipedia; --no-wiki under Options leaves the comparison out.",
                    OutputPatterns = new[] {
                        new FlowOutputPattern { Root = "reports", Pattern = "site-citation-check-*.md", Label = "Report" },
                    },
                },

                // ===== 3 · Deploy =====
                new FlowStep {
                    Id = "site-deploy-db",
                    Title = "Upload the site database to the server (manual)",
                    Description = "Run `deploy/oracle/deploy-db.sh` in a terminal, in the BeastieBot3 repository folder. It uploads the site database, switches the site on the server to it, and puts the previous database back if the site's health check fails.",
                    // The file the script uploads unless deploy.env sets SITE_DB.
                    InputSourceIds = new[] { "site-sqlite" },
                    Group = "3 · Deploy",
                    Note = "The deploy scripts read the server's address from deploy/oracle/deploy.env. deploy/oracle/README.md explains how to set up the server and that file.",
                    GuideTitle = "How to deploy the database",
                    GuideSteps = new[] {
                        "Wait until `site build-db` has finished. Do not run the script while a build is running.",
                        "In a terminal, in the BeastieBot3 repository folder, run `deploy/oracle/deploy-db.sh`. It uploads the file named by SITE_DB in deploy/oracle/deploy.env or, when SITE_DB is not set, by [Datastore] site_sqlite in BeastieBot3/paths.ini. To upload another file, give its path: `deploy/oracle/deploy-db.sh /path/to/site.sqlite`. If site_sqlite in paths.ini is a relative path, give the path this way too.",
                        "If the upload stops partway, run the script again. It continues the upload.",
                        "If the schema version changed (before the rebuild, the status line of \"Build the site database\" showed two schema versions), deploy the new site first: run `deploy/oracle/deploy-app.sh`, then `deploy/oracle/deploy-db.sh` straight away. The site on the server refuses a database with a different schema version, so it shows errors until deploy-db.sh finishes.",
                        "Check the site with `deploy/oracle/status.sh`. To go back to the previous database, run `deploy/oracle/rollback-db.sh`.",
                    },
                },
            },
        },

        // ---------------------------------------------------------------
        // Wiki/Wikidata Quality: curated grouping of report commands that
        // surface coverage gaps, freshness, sitelink mismatches.
        // ---------------------------------------------------------------
        new FlowDefinition {
            Id = "wiki-quality",
            Title = "Wikipedia / Wikidata quality",
            Description = "These read-only reports show which IUCN taxa have a Wikidata item or a Wikipedia article, whether P141 statements on Wikidata match the current Red List category, and which enwiki sitelinks point to a redirect, a disambiguation page or an article about a different taxon.",
            Steps = new[] {
                new FlowStep {
                    Id = "cache-status",
                    Title = "Inspect Wikipedia cache",
                    Description = "High-level row counts, queue depth and failed pages from the local Wikipedia cache.",
                    Commands = new[] { "wikipedia cache-status" },
                    InputSourceIds = new[] { "wikipedia-cache" },
                },
                new FlowStep {
                    Id = "coverage",
                    Title = "Wikidata coverage summary",
                    Description = "How many IUCN taxa have a matching cached Wikidata entity.",
                    Commands = new[] { "wikidata report-coverage" },
                    InputSourceIds = new[] { "iucn-main", "wikidata-cache" },
                },
                new FlowStep {
                    Id = "coverage-details",
                    Title = "Wikidata coverage details",
                    Description = "Per-taxon list of synonym-only matches and unmatched taxa grouped by taxonomy.",
                    Commands = new[] { "wikidata report-coverage-details" },
                    InputSourceIds = new[] { "iucn-main", "wikidata-cache" },
                    OutputPatterns = new[] {
                        new FlowOutputPattern { Root = "reports", Pattern = "wikidata-coverage-synonyms-*.md",  Label = "Synonym-only matches" },
                        new FlowOutputPattern { Root = "reports", Pattern = "wikidata-coverage-unmatched-*.md", Label = "Unmatched taxa" },
                    },
                },
                new FlowStep {
                    Id = "freshness",
                    Title = "IUCN freshness in Wikidata",
                    Description = "Checks whether the P141 statements on items in the Wikidata cache match the current Red List category, which Red List edition (P248) and retrieved date (P813) their references cite, and how many IUCN taxa have an item with P627 and with IUCN's scientific name as its taxon name (P225).",
                    Commands = new[] { "wikidata report-iucn-freshness" },
                    InputSourceIds = new[] { "iucn-main", "wikidata-cache" },
                    OutputPatterns = new[] {
                        new FlowOutputPattern { Root = "reports", Pattern = "wikidata-iucn-freshness-*.md" },
                    },
                },
                new FlowStep {
                    Id = "wiki-mismatches",
                    Title = "Wikipedia sitelink mismatches",
                    Description = "Wikidata entries whose enwiki sitelinks resolve to redirects, disambiguations, or mismatched taxa.",
                    Commands = new[] { "wikidata report-wiki-mismatches" },
                    InputSourceIds = new[] { "wikidata-cache", "wikipedia-cache" },
                    OutputPatterns = new[] {
                        new FlowOutputPattern { Root = "reports", Pattern = "wikidata-wiki-mismatches*.md", Label = "Markdown" },
                        new FlowOutputPattern { Root = "reports", Pattern = "wikidata-wiki-mismatches*.csv", Label = "CSV" },
                    },
                },
            },
            Outputs = new[] {
                new FlowResource { Label = "Reports output", Root = "reports", Path = "", Kind = "directory",
                    Description = "Reports whose file names start with wikidata-. \"Inspect Wikipedia cache\" and \"Wikidata coverage summary\" write no file; their results are in the job output." },
            },
        },

        // ---------------------------------------------------------------
        // IUCN Quality: reports specifically on the IUCN dataset itself.
        // ---------------------------------------------------------------
        new FlowDefinition {
            Id = "iucn-quality",
            Title = "IUCN data quality",
            Description = "These reports list errors and inconsistencies in scientific names, synonyms and narrative text fields, differences from the Catalogue of Life, taxa with no current assessment, subspecies and varieties whose species is not assessed, and failed assessment downloads. Some steps need the IUCN Red List database and others need the IUCN API cache; the \"Import IUCN data\" workflow builds both.",
            Steps = new[] {
                new FlowStep {
                    Id = "html-consistency",
                    Title = "HTML vs plain-text consistency",
                    Description = "Removes the HTML markup from the narrative text fields of each assessment in assessment_with_html.csv (assessments_with_html.csv up to release 2026-1) and compares them with the same fields in assessments.csv. Counts the assessments that differ in each field: rationale, habitat, threats, population, range, and use and trade.",
                    Commands = new[] { "iucn report-html-consistency" },
                    InputSourceIds = new[] { "iucn-main" },
                },
                new FlowStep {
                    Id = "taxonomy-consistency",
                    Title = "Taxonomy consistency",
                    Description = "Compares each assessment's scientific name with a name built from its genus, species, infraspecific rank and name, and subpopulation name fields. Also checks that the scientific name is the same in the assessments and taxonomy CSV files.",
                    Commands = new[] { "iucn report-taxonomy-consistency" },
                    InputSourceIds = new[] { "iucn-main" },
                },
                new FlowStep {
                    Id = "taxonomy-cleanup",
                    Title = "Taxonomy cleanup candidates",
                    Description = "Lists taxonomy values to clean up: extra spaces, tabs and non-breaking spaces in name and authority fields; scientific names that differ between the assessments and taxonomy CSV files; and infraspecific names that start with \"ssp.\", \"var.\" or another rank marker.",
                    Commands = new[] { "iucn report-taxonomy-cleanup" },
                    InputSourceIds = new[] { "iucn-main" },
                },
                new FlowStep {
                    Id = "col-crosscheck",
                    Title = "Crosscheck against Catalogue of Life",
                    Description = "Compares each IUCN taxon with the Catalogue of Life: whether CoL has the name, whether CoL treats the name as accepted or as a synonym, and whether the authority and the classification (kingdom to genus) match.",
                    Commands = new[] { "iucn report-col-crosscheck" },
                    InputSourceIds = new[] { "iucn-main", "col-sqlite" },
                    OutputPatterns = new[] {
                        new FlowOutputPattern { Root = "reports", Pattern = "iucn-col-crosscheck-*.txt" },
                    },
                },
                new FlowStep {
                    Id = "name-changes",
                    Title = "Taxon name changes",
                    Description = "Lists the SIS ids of taxa whose assessments in the IUCN API cache have different scientific names, with a table of each taxon's assessments. Most renames are not in this report: when IUCN renames a species, it usually gives the older assessments the new name too and keeps the old name only in their amendment text.",
                    Commands = new[] { "iucn report-name-changes" },
                    InputSourceIds = new[] { "iucn-api-cache" },
                    OutputPatterns = new[] {
                        new FlowOutputPattern { Root = "reports", Pattern = "iucn-name-changes-*.md" },
                    },
                },
                new FlowStep {
                    Id = "synonym-formatting",
                    Title = "Synonym formatting anomalies",
                    Description = "List IUCN synonyms with double spaces, stray punctuation, or other formatting issues.",
                    Commands = new[] { "iucn report-synonym-formatting" },
                    InputSourceIds = new[] { "iucn-api-cache" },
                    OutputPatterns = new[] {
                        new FlowOutputPattern { Root = "reports", Pattern = "iucn-synonym-formatting-*.md",  Label = "Markdown" },
                        new FlowOutputPattern { Root = "reports", Pattern = "iucn-synonym-formatting-*.csv", Label = "CSV" },
                    },
                },
                new FlowStep {
                    Id = "no-latest",
                    Title = "Cached taxa without current assessment",
                    Description = "Lists taxa in the IUCN API cache with no assessment marked \"latest\", grouped by taxonomy. These taxa may have been removed from the Red List, merged into another taxon or taxonomically reclassified.",
                    Commands = new[] { "iucn api report-no-latest" },
                    InputSourceIds = new[] { "iucn-api-cache" },
                    OutputPatterns = new[] {
                        new FlowOutputPattern { Root = "reports", Pattern = "iucn-no-latest-assessment-*.md",  Label = "Markdown" },
                        new FlowOutputPattern { Root = "reports", Pattern = "iucn-no-latest-assessment-*.csv", Label = "CSV" },
                    },
                },
                new FlowStep {
                    Id = "orphan-infraranks",
                    Title = "Orphan subspecies and varieties (species not assessed)",
                    Description = "Lists assessed subspecies and varieties whose species has no species-level assessment, grouped by taxonomy. `iucn api cache-infraranks --from-csv` or `iucn api cache-all --full` downloads them into the IUCN API cache by their SIS ids.",
                    Commands = new[] { "iucn report-orphan-infraranks" },
                    InputSourceIds = new[] { "iucn-main" },
                    OutputPatterns = new[] {
                        new FlowOutputPattern { Root = "reports", Pattern = "iucn-orphan-infraranks-*.md",  Label = "Markdown" },
                        new FlowOutputPattern { Root = "reports", Pattern = "iucn-orphan-infraranks-*.csv", Label = "CSV" },
                    },
                },
                new FlowStep {
                    Id = "failed-assessments",
                    Title = "Assessment downloads that keep failing",
                    Description = "Lists assessments whose most recent download attempt from the IUCN API failed, with the HTTP status, the number of failed attempts, and whether each is the taxon's latest assessment. HTTP 404 means the taxon's list of assessments includes the assessment, but requesting it returns \"not found\".",
                    Commands = new[] { "iucn api report-failed-assessments" },
                    InputSourceIds = new[] { "iucn-api-cache" },
                    OutputPatterns = new[] {
                        new FlowOutputPattern { Root = "reports", Pattern = "iucn-failed-assessments-*.md",  Label = "Markdown" },
                        new FlowOutputPattern { Root = "reports", Pattern = "iucn-failed-assessments-*.csv", Label = "CSV" },
                    },
                },
                // Building & projecting the IUCN API cache now lives in the "Import IUCN data"
                // workflow (the first tab) — that's where the CSV vs API routes are laid out.
            },
            Outputs = new[] {
                new FlowResource { Label = "Reports output", Root = "reports", Path = "", Kind = "directory",
                    Description = "Reports whose file names start with iucn-. \"HTML vs plain-text consistency\", \"Taxonomy consistency\" and \"Taxonomy cleanup candidates\" write no file; their results are in the job output." },
            },
        },
    };

    public static FlowDefinition? Find(string id) => All.FirstOrDefault(f => f.Id == id);
}
