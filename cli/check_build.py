# Runs build_r2 on a tiny synthetic dataset and checks the numbers and lookups behind the site, then checks how
# parse_meta names codes the PUR tables don't have yet. No data needed, under a second.
#   python3 cli/check_build.py
import json
import sys
import tempfile
from pathlib import Path
import duckdb
import pandas as pd

sys.path.insert(0, str(Path(__file__).parent))
import build_r2
import parse_meta

with tempfile.TemporaryDirectory() as tmp:
  d = Path(tmp)
  for sub in ("calpip", "census_data", "census_geos/crosswalks", "output", "meta"):
    (d / sub).mkdir(parents=True)
  con = duckdb.connect()
  sec, twp = "01M01N01E01", "MDM T01N R01E"
  # use 1 (2023) and use 2 share a cell, each with two AI rows. Use 2 reuses use 1's number, so only the rest of the
  # use key (here, the product lbs) tells them apart. Use 3 is non-ag (on a section, so a missing ag filter would
  # show), and use 4 matches it in everything but the use number, so the number must be in the key too. Use 1 (2022)
  # matches use 1 (2023) in everything but the year, so the year must be in the key
  con.sql(f"""copy (select * from (values
      ('1', '1', '{sec}', '{twp}', '2023-05', 'AG', 'G', '100', '5', 'a', 2.0, 10.0),
      ('1', '1', '{sec}', '{twp}', '2023-05', 'AG', 'G', '100', '5', 'b', 3.0, 10.0),
      ('1', '1', '{sec}', '{twp}', '2023-05', 'AG', 'G', '100', '5', 'a', 1.0, 4.0),
      ('1', '1', '{sec}', '{twp}', '2023-05', 'AG', 'G', '100', '5', 'b', 1.0, 4.0),
      ('3', '1', '{sec}', '{twp}', '2023-06', 'NON-AG', null, '200', '7', 'a', 7.0, 7.0),
      ('4', '1', '{sec}', '{twp}', '2023-06', 'NON-AG', null, '200', '7', 'a', 1.0, 7.0),
      ('1', '1', '{sec}', '{twp}', '2022-01', 'AG', 'A', '100', '6', 'a', 5.0, 10.0))
    t(use_number, county_cd, comtrs, MeridianTownshipRange, monthyear, usetype, aerial_ground, site_code, prodno,
      chem_code, lbs_chm_used, lbs_prd_used)) to '{d}/calpip/calpip_full.parquet'""")
  (d / "census_data/ca-county-dpr-xwalk.csv").write_text("FIPS,Area Name,DPR_ID\n06001,Alameda County,01\n")
  for file, col, rows in [("tract_intersections", "GEOID", "('t1', 0.25), ('t2', 0.75)"),
                          ("school_district_intersections", "FIPS", "('s1', 1.0)"), ("zip_intersections", "ZCTA5CE20", "('z1', 1.0)")]:
    con.sql(f"""copy (select '{sec}' AS CO_MTRS, * from (values {rows}) t({col}, AREA_RATIO))
      to '{d}/census_geos/crosswalks/{file}.parquet'""")
  demog = ", ".join(f'1 AS "{c}"' for c in build_r2.DEMOG_COLS)  # integers, like the real files
  for name, key, value, has_name in [("county", "FIPS", "06001", True), ("section", "comtrs", sec, False),
                                     ("township", "MeridianTownshipRange", twp, False), ("tract", "GEOID", "t1", True),
                                     ("school", "FIPS", "s1", True), ("zip", "GEOID", "z1", False)]:
    area_name = "'Somewhere' AS \"Area Name\", " if has_name else ""
    con.sql(f"""copy (select '{value}' AS "{key}", {area_name}2589988.110336 AS ALAND, {demog})
      to '{d}/output/ca-{name}-demography.parquet'""")
  for name, q in [("chemicals", "'a' AS chem_code, 'A' AS chem_name, 1.0 AS yearly_average"),
                  ("sites", "'100' AS site_code, 'S' AS site_name, 1.0 AS yearly_average"),
                  ("products", "'5' AS product_code, 'P' AS product_name, 1.0 AS yearly_average"),
                  ("chemical_class_labels", "'Class' AS label, 'C' AS id"), ("health_labels", "'Health' AS label, 'H' AS id"),
                  ("use_type_codes", "0 AS ai_type_ID, 'Type' AS ai_type"),
                  ("categories", "'a' AS chem_code, 'C' AS major_category, '0' AS ai_type, 'H' AS health")]:
    con.sql(f"copy (select {q}) to '{d}/meta/{name}.parquet'")

  build_r2.main(d)
  r2 = d / "r2"
  rows = lambda q: con.sql(q).fetchall()

  # product lbs count once per application, not once per AI row: 10 + 4 = 14 in May, not 28
  assert rows(f"select * from '{r2}/summary/county.parquet' order by monthyear") == [
    ("06001", "1", "2022-01", "AG", "A", 5.0, 10.0),
    ("06001", "1", "2023-05", "AG", "G", 7.0, 14.0),
    ("06001", "1", "2023-06", "NON-AG", None, 8.0, 14.0)]
  # use/: AI pounds per row; prd is the whole cell's product lbs on each AI row
  assert rows(f"select monthyear, prodno, chem_code, chm, prd from '{r2}/use/county.parquet' order by all") == [
    ("2022-01", "6", "a", 5.0, 10.0), ("2023-05", "5", "a", 3.0, 14.0), ("2023-05", "5", "b", 4.0, 14.0),
    ("2023-06", "7", "a", 8.0, 14.0)]
  # crosswalks split both pound columns by area; non-ag never reaches the non-county geographies
  assert rows(f"select geo, monthyear, chm, prd from '{r2}/summary/tract.parquet' order by all") == [
    ("t1", "2022-01", 1.25, 2.5), ("t1", "2023-05", 1.75, 3.5), ("t2", "2022-01", 3.75, 7.5), ("t2", "2023-05", 5.25, 10.5)]
  assert rows(f"select geo, monthyear, chem_code, chm, prd from '{r2}/use/tract.parquet' where geo = 't1' order by all") == [
    ("t1", "2022-01", "a", 1.25, 2.5), ("t1", "2023-05", "a", 0.75, 3.5), ("t1", "2023-05", "b", 1.0, 3.5)]
  for geo, key in [("section", sec), ("township", twp), ("school", "s1"), ("zip", "z1")]:
    assert rows(f"select geo, monthyear, chm, prd from '{r2}/summary/{geo}.parquet' order by all") == [
      (key, "2022-01", 5.0, 10.0), (key, "2023-05", 7.0, 14.0)], geo
  # geography table: area in square miles, demography as double (duckdb-wasm turns bigint into JS BigInt)
  geo = con.sql(f"select * from '{r2}/geo/county.parquet'")
  assert geo.fetchall() == [("06001", "Somewhere", 1.0) + (1.0,) * 16]
  assert {str(t) for t in geo.types[2:]} == {"DOUBLE"}, geo.types
  assert json.loads((r2 / "manifest.json").read_text()) == {"format": 1, "start_year": 2022, "end_year": 2023}
  # every lookup the explorer reads, with v1's keys and types: it picks each option's value and label by key name
  lookup = lambda name: json.loads((r2 / f"lookup/{name}.json").read_text())
  assert lookup("counties") == [{"Name": "Alameda County", "CountyCode": "1", "FIPS": "06001"}]
  assert lookup("chemicals") == [{"chem_code": "a", "chem_name": "A", "yearly_average": 1.0}]
  assert lookup("sites") == [{"site_code": "100", "site_name": "S", "yearly_average": 1.0}]
  assert lookup("products") == [{"product_code": "5", "product_name": "P", "yearly_average": 1.0}]
  assert lookup("chemical_classes") == [{"label": "Class", "id": "C"}]
  assert lookup("health") == [{"label": "Health", "id": "H"}]
  assert lookup("use_types") == [{"ai_type_ID": 0, "ai_type": "Type"}]
  # what the class, use type and health filters join on
  attrs = con.sql(f"select * from '{r2}/lookup/chem_attrs.parquet'")
  assert list(zip(attrs.columns, map(str, attrs.types))) == [
    ("chem_code", "VARCHAR"), ("major_category", "VARCHAR"), ("ai_type_ID", "VARCHAR"), ("health", "VARCHAR")]
  assert attrs.fetchall() == [("a", "C", "0", "H")]

# parse_meta: a code the PUR tables don't have yet is named from the CalPIP exports (the newest year's name wins), old
# float-style codes ('78.0') match their cleaned form, junk codes, which clean to '0', get no entry, and a code seen
# only on an adjuvant row (YEAR 'N/A' since CalPIP 2026.01) still gets its name
with tempfile.TemporaryDirectory() as tmp:
  d = Path(tmp)
  (d / "calpip").mkdir()
  (d / "pur/meta").mkdir(parents=True)
  parse_meta.DATA_DIR, parse_meta.pur_meta_dir = d, d / "pur/meta"
  cols = "YEAR, CHEMICAL_CODE, CHEMICAL_NAME, SITE_CODE, SITE_NAME, PRODUCT_NUMBER, PRODUCT_NAME"
  duckdb.sql(f"""copy (select * from (values ('2023', '3551', 'CHEM A', '10', 'SITE TEN', '5', 'PROD FIVE'),
      ('2023', '3551', 'CHEM A', '77', 'NEW SITE', '999', 'NEW NAME'), ('2023', 'GA', 'JUNK', 'GA', 'JUNK', 'GA', 'JUNK'),
      ('N/A', 'N/A', 'N/A', '79', 'ADJ SITE', '1000', 'ADJ PROD'))
    t({cols})) to '{d}/calpip/calpip_2023.parquet'""")
  duckdb.sql(f"""copy (select * from (values ('2022.0', '3551.0', 'CHEM A', '78.0', 'OLD SITE', '999.0', 'OLD NAME'))
    t({cols})) to '{d}/calpip/calpip_2022.parquet'""")
  (d / "pur/meta/chemical.txt").write_text("chem_code,chemname\n3551,CHEM A TABLE\n")
  (d / "pur/meta/site.txt").write_text("site_code,site_name\n10,SITE TEN TABLE\n")
  (d / "pur/meta/product.txt").write_text("prodno,product_name\n5,PROD FIVE TABLE\n")
  # the codes calpip_full uses, which is what parse_meta keeps
  used = pd.DataFrame({"chem_code": ["3551", "3551", "0", "0"], "site_code": ["10", "77", "78", "79"],
                       "prodno": ["5", "999", "0", "1000"]})
  names = {cfg["name"]: parse_meta.read_pur_meta(cfg, used).values.tolist() for cfg in parse_meta.PUR_META_FILES}
  assert names == {
    "chemicals": [["3551", "CHEM A TABLE"]],
    "sites": [["79", "ADJ SITE"], ["77", "NEW SITE"], ["78", "OLD SITE"], ["10", "SITE TEN TABLE"]],
    "products": [["1000", "ADJ PROD"], ["999", "NEW NAME"], ["5", "PROD FIVE TABLE"]],
  }, names

print("build ok")
