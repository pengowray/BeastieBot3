# Preparing the 2026-2 Red List observations site and site build

Findings of 10 and 11 December 2026, checked twice against the data (read-only). The API refresh
(session 3, cutoff 2026-12-08 17:15 UTC) had downloaded 158,000 of 193,541 taxon records and none of
the 366,333 assessment payloads; at about 59,000 payloads a day it should end around 17 December.

## Problems found in the 2026-2 export that affect our code (fix before any 2026-2 build)

1. **`NOTASSIGNED` and `INCERTAESEDIS`.** `taxonomy.csv` and `taxonomy_with_html.csv` now write these
   without the space (order 344 taxa, family 41, class 2, incertae sedis 3). `simple_summary.csv` and
   the API still write `NOT ASSIGNED`. All our code compares the exact text `NOT ASSIGNED`
   (`IucnNotAssignedRules`, `TaxonGroups`, `ProvisionalNamesProducer`), so no rule applies and
   "Notassigned" becomes a group name. Fix: store the spaced form in `IucnExportValues.Normalise`
   (tables `taxonomy`, `taxonomy_html`; class, order, family), then run `iucn import` once without
   `--force`, then rebuild the CoL placement, the site database and any lists. The site database
   built on 10 December 12:23 UTC has 21 such groups and must not be deployed.
   IUCN moved Pomacentridae and Plesiopidae to PERCIFORMES, so those two rules in
   `rules/iucn-not-assigned.yml` match nothing in 2026-2 (the other 6 still apply).
2. **New kingdom PROTOZOA** (class MYXOGASTREA: 308396080 Didymium aquatile, 308396174 Badhamia
   calcaripes). Not named in `Audit/TaxonGroups.cs`, `Wikipedia/WikiPageKingdom.cs`,
   `WikipediaLists/IntroProseBuilder.cs`, `SiteBuild/StatusListNameIndex.cs`, `rules/taxa-groups.yml`.
3. **4,697 new taxa have no row in the common names store**, so they get no English name on the
   site. `common-names aggregate` skips taxa it does not have; run `common-names init` first. The
   `public-site` workflow step and `docs/public-site.md` name only `aggregate`.
4. **Two new no-scope assessments** need entries in `rules/iucn-probable-scopes.yml`: 302499847
   Epipactis purpurata (NT, 2023) and 308072934 Isoetes todaroana (EN, 2023). Both: `export_countries`
   lists only Greece, and the credits name Greek evaluators (National Red List of Greece). Check
   their citations once the payloads are cached.
5. **13 species are counted twice by `TaxonFilterSql.GlobalSpeciesPredicate`**: each has a Global
   assessment and a no-scope (national) assessment, which the `scopes = ''` clause counts as
   global; 6 of them have two different categories. Owner's decision.
6. Smaller export-reader fixes: `IucnExportLanguages` ("Greek, Ancient (to 1453)" is `grc`, Manchu is
   `mnc`); `IucnExportAssessmentDetails` splits a credit entry at " | " inside brackets (117
   assessments); `IucnExportTaxonNames` loses a synonym's infraspecific part (about 60 taxa).
   Assessment 13265894's citation has an email address as its last author, and the site stores it in
   `citation_json` (never print it).
7. Not yet in CLAUDE.md's list of 2026-2 export changes: `assessmentDate` is
   `YYYY-MM-DD 00:00:00+00:00`; `taxonomy.authority` has bare `&` (the HTML table keeps `&amp;`);
   `realm` is filled for 186,129 assessments (the 75,786 figure there is `conservationActions`, now a
   list of action names); `infraType` values are `subspecies`, `subspecies (plantae)`, `variety` (the
   "Assessment Types" section says `ssp.`); assessment 253141827 is in `assessments.csv` twice with
   different text (the import keeps the first); `simple_summary.csv` has class and order swapped and
   `fao.csv` has 3 of 4 status columns under the wrong header; `synonyms.csv` and `common_names.csv`
   repeat rows once per assessment (25,016 and 45,889 exact copies, removed at import).

## Watch when the first assessment payloads arrive

The refreshed API **taxon records** have no African regional scope at all (0 of the values Central,
Eastern, Northeastern, Northern, Pan-, Western Africa, S. Africa FW; 2,738 latest assessments now
have `scopes: []`), while the 2026-2 CSV still gives every one of them its African scope. Read
`$.scopes` of payloads 13062096 (Northeastern Africa in the CSV) and 72365192 (Global, Pan-Africa) as
soon as `cache-assessments` has fetched them. If the payloads lack them too, `empty-scope` grows from
about 54 rows to about 2,900, and the site build, the API projection and the lists read empty scopes
for those assessments (`SiteApiTaxaReader`, `IucnTaxaHeaders`, `IucnAssessmentJsonParser`,
`IucnApiAssessmentDetails`, `IucnListQueryService`, `IucnAssessmentCitationParser`). It would also be
an observation for IUCN.

Checked on 11 December: the payloads lack them too. 283500626 (Northern Africa in the CSV), downloaded
that day, has `scopes: []`, and its citation no longer has "(Northern Africa assessment)". The site
build now takes the regions from `rules/iucn-african-scopes.csv` (3,004 assessments); `empty-scope`,
the API projection and the lists do not yet. All regional scopes of the old payloads are saved in
`iucn-api-regional-scopes-before-2026-2-refresh.csv` in the datastore folder (45,729 assessments).

## Audit site (`redlist audit-site`) for 2026-2

Output folder: the default is `reports/redlist-audit-2026` for every release. That folder is the
2026-1 site (git repo, CNAME `redlist-obs-2026.pengowray.com`, last commit 6 September, an
uncommitted rebuild of 3 October), and a default run rewrites 70 of its 78 files. The CoL flow's
"Rebuild the Red List audit site" button does the same. Until the folder is per release, always pass
`--output`. The public address answered 404 on 10 December.

Old files are never removed: `name-changes` returns nothing on every run, counts as skipped, and
skipped reports turn pruning off.

| Report | 2026-1 | 2026-2 trial | Final now? |
| --- | --- | --- | --- |
| empty-scope | 52 | 54 | No: payloads, `--csv-missing`, tombstone pass |
| failed-assessments | 3 | 3 | No: whole session |
| no-latest | 4,223 | 4,281 | No: `cache-taxa` (expected about 4,690) |
| orphan-infraranks | 358 | 349 | Yes |
| provisional-names | 4 | 5 | Nearly: rebuild after `cache-taxa` |
| field-hygiene | 8 | 6 | Yes |
| taxonomy-cleanup | 1,099 | 1,103 | Yes |
| taxonomy-consistency | 4 | 0 | Yes (IUCN fixed MIcrocephalophis) |
| html-consistency | 525 | 207 | Rows yes; 198 are false (below) |
| synonym and common-name pages, CoL pages | | | After `cache-taxa`; CoL is now COL26.10 (2026-1 used COL26.7) |

Code and text that are wrong for 2026-2:

- `HtmlConsistencyProducer`: 198 of 207 rows are false differences. Both files hold the same
  invisible character (zero-width space, soft hyphen, U+FEFF, U+200E, U+2060); the producer deletes it
  on the HTML side and turns it into a space on the plain side. Fixed comparison: 9 rows. IUCN fixed
  all 328 empty or truncated plain-text fields of 2026-1, so the page's blurb and suggestion are
  wrong. The file name is `assessment_with_html.csv` from 2026-2 (15 strings, 2 in `AuditAssets.cs`).
  Possible new page: invisible characters in narrative text (530 fields, 465 assessments).
- `EmptyScopeProducer`: hard-coded 2026-1 text (the four `_new` records are gone; 297325963 is now
  Aquilegia ottonis; "until shortly before this site release"). Row bugs: a CSV-only row says it is
  in both sources; `latest` comes from a stale payload; tombstoned ids are not skipped; "no other
  assessment with a scope" is said for a taxon absent from the CSV.
- `field-hygiene`: does not say that `taxonomicNotes` is empty for every taxon in 2026-2 (50,271 had
  notes in 2026-1); rows have no `Key`. `taxonomy-cleanup`: 60 duplicate rows (one per assessment).
- `provisional-names`: Notogomphus gorilla is already taxon 84380222; a detail prints "NOTASSIGNED"
  as a family.
- `docs/redlist-audit-site.md` line 179: the CSV export now has synonyms. `FlowCatalogue.cs` line 354
  says skipped CoL pages are removed; the code keeps them.
- Name reports (`common-name-issues`, `synonym-whitespace`, `synonym-markup`, `synonym-name-notes`)
  read the API `taxa` JSON directly, not `IucnTaxonNamesSource`, so they wait for `cache-taxa`.
  Moving them to `export_synonyms` / `export_common_names` needs a new scan (the export keeps
  whitespace and notes exactly as the API does), except `synonym-markup`: the export removes tags
  and decodes entities, so that page stays on the API.
- Bug: the name reports and the CoL crosscheck also read the 4,694 API records of old ids that are
  not in the release (for example 9281 Glyphis gangeticus, now 169473392).
- Bug: `IucnSynonymIndex.BareName` does not remove HTML from `genus_name` / `species_name`
  (`<i>Galerella</i>`, 266 keys); pass each part through `IucnNameText.CleanName`.
- `ColCrosscheckProducer.cs` line 64 hard-codes `ApiFirst`. `synonym-whitespace`: 96.9% of the
  double spaces come from whitespace at the start or end of `genusName`, `speciesName` or
  `speciesAuthor`, which is a better suggestion than the current one.
- `release-counts.yml` has the 6 September 2026-1 counts; the published 3 October CSVs differ
  (no-latest 4,223, html-consistency 525). Decide which is the baseline.
- All `commentary.yml` entries are pinned to 2026-1, so none shows for 2026-2 (intended).

Possible new observations from the 16 export tables: the export-file faults in item 7 above;
credits with only an email address (15,522 entries in 14,751 assessments; never print one); 13,312
threatened assessments with no threat rows and neither threat flag; AOO larger than EOO (385);
1,380 synonyms that are another taxon's accepted name; 6,949 taxa with names but no main name;
84 Global assessments reissued under a new id with no DOI row (word after the payloads arrive);
assessment 299347255 Bettongia ogilbyi published in 2026 under criteria version 2.3.

A repeatable `iucn compare-releases` command does not exist; the comparison above was done by hand
(4,697 taxa added, 501 removed, 232 species re-identified under a new id, 11,096 assessments added,
6,689 removed, 3,632 given a new id with the same date and category, 781 global species changed
category). Worth building before the next release.

## Data sources for the site build

Update before the 2026-2 site build (none calls the IUCN API):

- `common-names init`, then `common-names aggregate` (item 3 above).
- `wikipedia fetch-group-titles`, `wikispecies fetch`, `wikipedia fetch-taxonomy-templates` (still
  at 2026-1 / October).
- `wikidata iucn-assessment-items` (close to the build).
- `classifications import --source worms --download` (newer, 1 December) and `--source powo`
  (2 December).
- `statuses red-lists-import` (Denmark and Ukraine plants changed; then check the Ukraine citation
  in `rules/status-lists/national-red-lists.yml`), `statuses cites-import`, `statuses salve-import`.
- Optional: `sprat download` + `sprat import --force`, `statuses ecos-import`,
  `iucn api green-status`.
- Decide: Catalogue of Life COL26.11 XR (2026-11-20, 1.26 GB) is out; local is COL26.10.
- Check by hand: AviList v2026 (avilist.org refuses scripts); IUCN's Table 7 for 2026-2 (the old
  summary statistics page answers 404 since 4 December; look under `/statistics` and
  `/assessment/reasons-changing-category`).
- Cannot update yet: GBIF's copy of the IUCN checklist is still 2026-1; Japan's host is down until
  late January 2027 (do not run `statuses japan-import`).
- Current: GBIF backbone, Wikipedia titles dump (3 December), MDD v2.5, Reptile Database, AmphibiaWeb,
  WCVP, IOC 15.2, ITIS, NatureServe, JNCC, France, 27 of 29 GBIF red lists.
- The DOI cache gains nothing from `--refresh-crossref` (none of Crossref's 19 new works is an
  assessment); every 10.83278 DOI is already in the export's DOI list.

After the refresh session closes, in order: `iucn import` (no `--force`; stores `NOT ASSIGNED`
with the space, code in 1648dbf), `common-names init`, `iucn compare-sources` (expect the 591 stale citation
names to be gone), `iucn api project-view`, `common-names aggregate --source iucn`,
`iucn resolve-dois --scope latest-regional` (3,666 regional 2026 assessments have no DOI row),
`col build-placement` (last, because the placement stamp is the IUCN file's size and time),
`site build-db`, `site check-citations`, then `redlist audit-site --output <new folder>`.

Small code follow-ups: `iucn api refresh-status`, `cache-all --status`,
`statuses natureserve-fetch --status` and `checklists gbif-fetch --status` open their store
read-write.
