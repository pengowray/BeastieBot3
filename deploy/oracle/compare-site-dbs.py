#!/usr/bin/env python3
"""Compares two site databases built by `site build-db`, to check a new build before deploy-db.sh.

    python3 deploy/oracle/compare-site-dbs.py OLD.sqlite NEW.sqlite

OLD is usually the live database or a build of the same IUCN release with the previous code. Prints:
assessment rows only in one database; per-column differences on assessments in both, with examples;
DOIs lost, changed or added (a changed DOI on an existing assessment needs a look before deploying);
taxon_area rows only in one; IUCN names (source 'iucn') only in one; and tables whose row counts
differ. Columns that read caches which change between builds (Wikidata, Wikipedia) differ a little
even when the code is the same.
"""
import json
import sqlite3
import sys
from collections import Counter

base_path, new_path = sys.argv[1], sys.argv[2]
db = sqlite3.connect(f"file:{new_path}?mode=ro", uri=True)
db.execute(f"ATTACH 'file:{base_path}?mode=ro' AS b")

DOI_KEYS = {"Doi", "DoiSource", "DoiCreated", "RegisteredName"}


def cj(text):
    return json.loads(text) if text else None


def strip(c):
    return None if c is None else {k: v for k, v in c.items() if k not in DOI_KEYS}


print("== assessment rows")
print("new", db.execute("select count(*), sum(is_latest) from assessment").fetchone(),
      "base", db.execute("select count(*), sum(is_latest) from b.assessment").fetchone())
print("only in new", db.execute("select count(*) from assessment where assessment_id not in (select assessment_id from b.assessment)").fetchone()[0],
      "only in base", db.execute("select count(*) from b.assessment where assessment_id not in (select assessment_id from assessment)").fetchone()[0])

cols = ["taxon_id", "scope", "is_latest", "category", "possibly_extinct", "possibly_extinct_in_the_wild", "criteria",
        "criteria_version", "year_published", "assessment_date", "population_trend", "population_size",
        "generation_length", "replaced_by_assessment_id", "has_taxonomic_notes", "api_not_found", "credits"]
sel = ", ".join(f"n.{c}, o.{c}" for c in cols)
rows = db.execute(f"select n.assessment_id, n.citation_json, o.citation_json, {sel} from assessment n join b.assessment o using(assessment_id)")
diff = Counter()
examples = {}
doi_lost, doi_changed, doi_added = [], Counter(), Counter()
doi_changed_ex = []
cit_added = 0
for r in rows:
    aid, nc, oc = r[0], cj(r[1]), cj(r[2])
    vals = r[3:]
    for i, c in enumerate(cols):
        if vals[2 * i] != vals[2 * i + 1]:
            diff[c] += 1
            examples.setdefault(c, []).append((aid, vals[2 * i + 1], vals[2 * i]))
    if oc is not None and nc is None:
        diff["citation lost"] += 1
        examples.setdefault("citation lost", []).append(aid)
    elif oc is None and nc is not None:
        cit_added += 1
    elif oc is not None and strip(oc) != strip(nc):
        diff["citation (not DOI)"] += 1
        examples.setdefault("citation (not DOI)", []).append((aid, strip(oc), strip(nc)))
    od = oc.get("Doi") if oc else None
    nd = nc.get("Doi") if nc else None
    if od and not nd:
        doi_lost.append(aid)
    elif od and nd and od.lower() != nd.lower():
        doi_changed[oc.get("DoiSource")] += 1
        if len(doi_changed_ex) < 12:
            doi_changed_ex.append((aid, oc.get("DoiSource"), od, nd))
    elif nd and not od:
        doi_added[nc.get("DoiSource")] += 1

print("citations added (rows with no citation before):", cit_added)
print("field differences:", dict(diff))
for c, ex in examples.items():
    print(f"  {c}: {ex[:4]}")
print("(a) DOI lost:", len(doi_lost), doi_lost[:10])
print("(b) DOI changed, by old source:", dict(doi_changed))
for e in doi_changed_ex:
    print("   ", e)
print("DOI added, by new source:", dict(doi_added))
print("DOI sources new:", db.execute("select json_extract(citation_json,'$.DoiSource'), count(*) from assessment group by 1").fetchall())
print("DOI sources base:", db.execute("select json_extract(citation_json,'$.DoiSource'), count(*) from b.assessment group by 1").fetchall())

print("== taxon_area")
print("only new", db.execute("select count(*) from (select * from taxon_area except select * from b.taxon_area)").fetchone()[0],
      "only base", db.execute("select count(*) from (select * from b.taxon_area except select * from taxon_area)").fetchone()[0])

print("== IUCN names (source iucn)")
q = "select taxon_id, name, name_type, ifnull(language,''), is_preferred, ifnull(authority,'') from {} where source='iucn'"
new_names = Counter(db.execute(q.format("name")).fetchall())
base_names = Counter(db.execute(q.format("b.name")).fetchall())
only_new = new_names - base_names
only_base = base_names - new_names
taxa_new = {r[0] for r in only_new}
taxa_base = {r[0] for r in only_base}
base_taxa_with_names = {r[0] for r in base_names}
print("rows only new", sum(only_new.values()), "in taxa", len(taxa_new),
      "of which taxa that had IUCN names before", len(taxa_new & base_taxa_with_names))
print("rows only base", sum(only_base.values()), "in taxa", len(taxa_base))
for t in sorted(taxa_base)[:5]:
    print("  base-only", t, [r for r in only_base if r[0] == t][:4], "new:", [r for r in only_new if r[0] == t][:4])
for t in sorted(taxa_new - base_taxa_with_names)[:3]:
    print("  new taxon names", t, [r for r in only_new if r[0] == t][:4])

print("== other tables row counts")
for t in ["taxon", "name", "credit_name", "category_change", "possibly_extinct_listing", "infraspecific_name", "taxon_link",
          "taxon_external_id", "green_status", "other_status", "area"]:
    n = db.execute(f"select count(*) from {t}").fetchone()[0]
    o = db.execute(f"select count(*) from b.{t}").fetchone()[0]
    if n != o:
        print(f"  {t}: base {o:,} new {n:,} ({n - o:+,})")
