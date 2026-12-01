# Runbook: data pipeline on R2 and GitHub Actions

For developers. The step-by-step guide for people adding data is [docs/updating-the-data.pdf](docs/updating-the-data.pdf).

**Two R2 buckets**, so a leaked uploader key can't change what the site serves:

| Bucket | Holds | Who writes |
|---|---|---|
| `pesticide-data-raw` (private) | inputs, a mirror of `data/` | uploaders (Cyberduck + their own key), admins |
| `pesticide-data` (public via custom domain) | `v*/` builds, `manifest.json`, `preview.json`, `duckdb-wasm/` (code every visitor runs) | CI and admins only |

**GitHub:** the workflows' secrets live in a `data` environment that only runs from `main`, and changes to `main` need an approving review from someone else. Without that review rule, anyone with Write or Maintain (needed to start workflows) could open a pull request that adds a workflow using `environment: data`, merge it themselves, and read the CI key, which can change `duckdb-wasm/`, the code every visitor runs.

## State on 2026-12-01

- [x] `pesticide-data` holds `v1/` (it matches the local build; `reference_queries.py` passes all 31 cases reading it from R2), the explorer's DuckDB runtime in `duckdb-wasm/`, and the builds since. `v1/` has immutable cache headers.
- [x] The first Build data run on GitHub (`v20261201-1622`, from `main` at the merge of PR #2) showed 0.00% for every year against `v1`. It was published on 2026-12-01, so `manifest.json` and `preview.json` point at it. It differs from `v1` only in township IDs (+182,696 lbs on townships) and in 24 products and 3 sites now named in the lookups. To go back, publish `v1`.
- [x] The custom domain `https://pesticide.cdn.uchicago-dsi.org` serves `pesticide-data`, with CORS open to any origin (steps 1 and 2).
- [x] `pesticide-data-raw` holds the inputs, and they're gone from the public bucket (step 3, 2026-12-01).
- [x] GitHub:
  - the `data` environment exists, deployable from `main` only (2026-10-08);
  - `main` requires a pull request with 1 approval, including approval of the most recent push (2026-12-01);
  - the variables `R2_BUCKET` and `R2_RAW_BUCKET` are set (2026-10-08).
- [x] The explorer reads from R2: dsi-rse/cpr-explorer-v2#17 went live at https://pesticideinfo.uchicago-dsi.org on 2026-12-01, so Publish data now changes the live site.
- [ ] The `R2_*` secrets are repo-level, so any branch workflow can read them. Move them into the `data` environment and delete the repo copies (step 6). The old `AWS_*`, `BATCH_*` and `ECR_REPOSITORY_NAME` secrets are only used by the old Batch workflow, which no longer affects the live site. Delete them, deactivate that key in AWS IAM, and disable the workflow.
- [ ] Uploader keys. See step 5, and test one in Cyberduck before sending it.

## One-time setup

The commands use rclone with a remote named `r2` (`rclone config`: type `s3`, provider `Cloudflare`, endpoint `https://<account id>.r2.cloudflarestorage.com`, with an admin key that can reach both buckets).

1. **Custom domain, `pesticide-data` only** (done: `pesticide.cdn.uchicago-dsi.org`). In the bucket's Settings, connect a custom domain under Custom Domains. The explorer has this domain built in as its data host (`DATA_HOST` in its `src/manifest.ts`; `VITE_DATA_URL` overrides it), so moving to another domain needs an explorer change. Don't use `r2.dev` for the site: it's rate-limited and not cached. Leave `pesticide-data-raw` with no public access.
2. **CORS on `pesticide-data`** (done). Allow any origin. The files are public and read-only, and no request carries credentials. The explorer also runs on many origins: the live site, Cloudflare preview URLs for each branch, pages that embed it, and localhost. Its CI checks the DuckDB runtime with an arbitrary `Origin`, so an allowlist would break that check too.
   ```json
   [{"AllowedOrigins": ["*"],
     "AllowedMethods": ["GET", "HEAD"], "AllowedHeaders": ["*"],
     "ExposeHeaders": ["Content-Length", "Content-Range", "Accept-Ranges", "ETag"],
     "MaxAgeSeconds": 86400}]
   ```
3. **Split the inputs out.** `pesticide-data-raw` must mirror `data/`: Build data reads from it, and the geography steps (`download_geo`, `intersect`, `output`) read `data/census_data/`, `data/census_geos/` and `data/geo/`. `raw/` holds only what Build data downloads, so the geography sources are only at the bucket root today.
   - Create `pesticide-data-raw` in the dashboard. Then do server-side copies: the build inputs, then the geography sources (without overwriting what `raw/` provided), then the old folders no code reads, into `reference/`. The leading `/` anchors each pattern at the bucket root, so `v1/geo/` and `raw/pur/` don't match.
     ```bash
     rclone copy r2:pesticide-data/raw r2:pesticide-data-raw
     rclone copy r2:pesticide-data r2:pesticide-data-raw --ignore-existing --include "/{census_data,census_geos,geo,output}/**"
     rclone copy r2:pesticide-data r2:pesticide-data-raw/reference --include "/{community vars,legacy,live,meta,pur,sections}/**" --include "/R13494891_SL050.csv"
     ```
   - Before deleting anything, check that every file has a copy. Each check writes the files missing from the new bucket to a `missing-*.txt` list. It also reports differences, which are expected where `raw/` had its own, newer copy of a file. `calpip_full.parquet` is left out: `cli clean` rebuilds it, and it doesn't belong in the uploaders' folder.
     ```bash
     rclone check r2:pesticide-data/raw r2:pesticide-data-raw --one-way --missing-on-dst missing-raw.txt
     for d in calpip census_data census_geos geo output; do rclone check "r2:pesticide-data/$d" "r2:pesticide-data-raw/$d" --one-way --exclude "/calpip_full.parquet" --missing-on-dst "missing-$d.txt"; done
     for d in "community vars" legacy live meta pur sections; do rclone check "r2:pesticide-data/$d" "r2:pesticide-data-raw/reference/$d" --one-way --missing-on-dst "missing-ref-${d// /-}.txt"; done
     rclone check r2:pesticide-data r2:pesticide-data-raw/reference --one-way --include "/R13494891_SL050.csv" --missing-on-dst missing-root.txt
     cat missing-*.txt   # must print nothing
     ```
     If a list isn't empty, find out why before copying anything. `calpip/` must hold only the current zip or `calpip_<year>.parquet` for each year: Build data reads every zip there, so an old zip copied in would replace a newer export.
   - Then remove the inputs from the public bucket. List first, delete second:
     ```bash
     rclone lsf r2:pesticide-data --max-depth 1
     rclone purge r2:pesticide-data/raw
     for d in calpip census_data census_geos "community vars" geo legacy live meta output pur sections; do rclone purge "r2:pesticide-data/$d"; done
     rclone deletefile r2:pesticide-data/R13494891_SL050.csv
     ```
   - Afterwards `pesticide-data` should hold only `v1/`, `duckdb-wasm/`, `manifest.json` and `preview.json`.
4. **Pointers and cache headers for `v1`** (done 2026-10-08). The manifest is `data/r2/manifest.json`: `{"format": 1, "start_year": 2017, "end_year": 2023, "version": "v1"}`, written to `v1/manifest.json`, and with `Cache-Control: no-cache` to `manifest.json` and `preview.json`.
5. **Keys**, under R2 → Manage API tokens. Revoke any key that's broader than its holder needs.
   - **CI:** Object Read & Write on both buckets. It goes into the `data` environment (step 6).
   - **Uploaders (PAN):** Object Read & Write on **`pesticide-data-raw` only**, one token per person so each can be revoked alone. Send them three values: Server (`<account id>.r2.cloudflarestorage.com`), Access Key ID and Secret Access Key. A token limited to one bucket can't list the account's buckets, so the guide has them enter `pesticide-data-raw` as the connection's Path (Cyberduck: Open Connection → More Options → Path). Before sending the first keys out, connect once with a real uploader token by following the guide, and upload and delete a test file in `calpip/`.
   - **Admins:** use your own keys for rclone. Never hand an uploader a key that reaches `pesticide-data`.
6. **GitHub** (open-spatial-lab/cpr; the environment and bucket variables were done 2026-10-08, the approval rule 2026-12-01):
   - Under Settings → Environments, create `data` and set Deployment branches to **Selected branches** with the rule `main`. Add the secrets `R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID` and `R2_SECRET_ACCESS_KEY` there.
   - Move the old pipeline's `AWS_*` and `BATCH_*` secrets into `data` too, then delete the repo-level copies. Until then, any workflow on any branch can read them.
   - Variables (not secret, repo level is fine): `R2_BUCKET=pesticide-data`, `R2_RAW_BUCKET=pesticide-data-raw`. `SITE_URL=https://pesticideinfo.uchicago-dsi.org/`, the page the explorer runs on: Build summaries link to `$SITE_URL?preview`, so it must not already contain a `?`.
   - Under Settings → Branches, protect `main`: require a pull request before merging, with **at least 1 approval** and **Require approval of the most recent reviewable push**, so nobody can merge a workflow change alone. Admins can still bypass. Do this before adding secrets to `data` or giving anyone Write.
   - Under Settings → Actions → General, check that **Allow GitHub Actions to create and approve pull requests** is off. It was off for this repo on 2026-12-01; the organization can also turn it on. If it's on, a workflow could approve its own pull request and get around the review rule.
   - Give uploaders the Write role so they can start the workflows, which all run from `main`.
7. **Guide details** (done 2026-12-01). The explorer URL is in `docs/guide/make_guide.py`; regenerate the PDF when it changes (see Routine work).
8. **Smoke test after merge.** The Run workflow button only appears for workflows on `main`. Run **Build data**:
   - `Check the pipeline logic` should pass;
   - the summary should show every year at 0.00% against `v1`, and no chemicals missing categories.

   It differs from `v1` only in township IDs (the fix in PR #2) and in the 24 products and 3 sites now named in the lookups. Publishing it puts those on the live site.

## Front-end cutover (cpr-explorer-v2), done 2026-12-01

1. [dsi-rse/cpr-explorer-v2#17](https://github.com/dsi-rse/cpr-explorer-v2/pull/17) implements [fe-migration/PLAN.md](fe-migration/PLAN.md). The explorer reads `manifest.json` (or `preview.json` with `?preview`) from `https://pesticide.cdn.uchicago-dsi.org`, refuses any `format` but 1, and its `pnpm parity` passes against `/v1`.
2. Merge and deploy it. It needs no build variable, because the data host is the default in its `src/manifest.ts`. Cloudflare Workers Builds deploys the explorer's `main` to https://pesticideinfo.uchicago-dsi.org.
3. Check the live site and `<site>?preview`, then set the `SITE_URL` variable in this repo.
4. From then on, data updates are Build data, then Publish data, with no FE deploys. Remove the "Until the switch-over" box from the guide and the transition note from the README.

**What the explorer depends on in `pesticide-data`:**
- `manifest.json` and `preview.json`, served `no-cache`.
- `v1/`. Keep it: the explorer's `pnpm parity` and the fixtures in `fe-migration/` are pinned to it.
- `duckdb-wasm/<package version>/`: the browser's DuckDB runtime. The explorer's `scripts/duckdb-runtime.ts` uploads it brotli-compressed (`Content-Encoding: br`). Don't delete a version that a deployed explorer still loads.
- If you add a Cloudflare cache rule, limit it to `v*/` and `duckdb-wasm/`. Edge-caching `manifest.json` or `preview.json` would delay publishes and rollbacks.

## Changing the file format

The manifest's `format` tells the explorer which file layout a build uses. The explorer refuses any format it wasn't written for and shows "Error loading data", so publishing a build in a new format takes the site down.

- **Additive changes keep the format:** new files, new lookup entries, and new columns in `use/`, `summary/` or `lookup/`, since the explorer selects those columns by name. New columns in `geo/` do show up in the explorer's table and downloads, because it selects every geo column, so check them in `?preview`.
- **Breaking changes bump it:** renaming, removing or retyping a file or column, or changing how `use/` rows are grouped (`CELL` in `cli/build_r2.py`; the explorer takes `max(prd)` per cell). Bump `format` in `build_r2.py`, ship an explorer that reads both the old and the new format, and only then publish.
- Publish data refuses a build whose format differs from the live one unless **Allow a file format change** is ticked. Rolling back across a format change also needs an explorer that reads the older format.

## Retire AWS (after the new FE has run cleanly for a couple of weeks)

Until then, the old path still works: **Actions → Run AWS Batch Job (old pipeline)** starts the frozen ECR image, which updates nectr. Nothing in this repo can rebuild that image, so don't delete it early. If you use it, also copy the zip into `pesticide-data-raw/calpip/` so the two paths stay in step.

1. Export anything worth keeping from the S3 buckets `pesticide-explorer-raw-data`, `test-bucket-osl-cpr` and `cpr-pan-backup`.
2. Delete the Batch job queue, job definition and compute environment, the ECR repository `pan-data-update`, and the S3 buckets.
3. Tear down nectr: the Webiny/Pulumi stack (Lambda, API Gateway, CloudFront, DynamoDB).
4. Delete `.github/workflows/aws-batch.yml`, the `AWS_*` and `BATCH_*` secrets, and the nectr calls in `docs/*.html`.

## Routine work

| Task | How |
|---|---|
| Add a year | Upload the CalPIP zip to `pesticide-data-raw/calpip/`, run Build data, check the summary and preview, then run Publish data with the version name. |
| Re-pull a year | Same, and delete that year's older zip. If both are there, the newest upload wins. |
| Roll back | Run Publish data with the previous version. Every publish summary names the one it replaced. If its file format differs from the live one, see [Changing the file format](#changing-the-file-format). |
| New chemicals in the summary's "no class or health information" list | Add them to `AI Cat Data.xlsx` (PAN), upload it to `pesticide-data-raw/pur/meta/`, run Build data. |
| Update PUR code tables | Optional. Product, site and chemical names missing from the `.txt` tables are taken from the CalPIP exports. Upload newer tables from DPR's annual PUR release to `pesticide-data-raw/pur/meta/` if you want DPR's canonical names. |
| New census geography or ACS data | Locally: `pip install geopandas requests bs4`, then `python3 cli download_geo`, `intersect` and `output`. Upload the changed files to `census_geos/`, `census_data/` and `output/` in `pesticide-data-raw`, then run Build data. |
| Run the pipeline locally | `rclone copy r2:pesticide-data-raw data --exclude "/reference/**"`. Use **copy, not sync**: `data/` also holds files git tracks (`data/pur/*.json`, `data/sections/sections.parquet`), and `sync` would delete them. To clear stale year files, sync only that folder: `rclone sync r2:pesticide-data-raw/calpip data/calpip`. Then run `python3 cli/check_clean.py && python3 cli/check_build.py && python3 cli clean && python3 cli meta && python3 cli build_r2`. The output is `data/r2/`. `python3 cli compare data/r2 <other build dir>` diffs yearly totals. |
| Check the FE query contract | `python fe-migration/reference_queries.py <dir or URL of a build>` should print "all cases match the API". Against `v1` every case must match. Later builds report `map_township_ag` as an expected difference, as long as no geography went missing. |
| Regenerate the guide | `pip install reportlab && python docs/guide/make_guide.py` |
| Upgrade duckdb, pandas or pyarrow | Bump the pins in `requirements.txt`, run both checks, rebuild, and run the reference check. Every year in `compare` against the live build should stay at 0.00%. |

Old versions are kept on purpose, since they make rollback possible. Each is about 420 MB, which costs well under a cent a month on R2. Never delete `v1/`: the explorer's parity check and the reference check read it.

## When things break

- **Build data fails at "Download inputs", or downloads nothing**:
  - the `R2_RAW_BUCKET` variable is wrong;
  - the CI token lacks access to the inputs bucket;
  - or the `data` environment has no `R2_*` secrets. The aws errors then show the endpoint `https://.r2.cloudflarestorage.com`, and Publish data reports "No build found".
- **A run fails at the start with "not allowed to deploy to data"**: it was started from a branch other than `main`.
- **Publish data says the build's file format differs from the live site's**: see [Changing the file format](#changing-the-file-format).
- **aws-cli errors mentioning checksums or `x-amz-checksum`**: the workflows set `AWS_REQUEST_CHECKSUM_CALCULATION` and `AWS_RESPONSE_CHECKSUM_VALIDATION` to `when_required`. Keep them if you copy the commands elsewhere.
- **"missing CalPIP columns"**: the uploaded zip is a summary or lacks columns. Re-request it from CalPIP with all output columns and "Summarize the data" unchecked.
- **The FE shows CORS errors**: the bucket's CORS policy no longer allows any origin (setup step 2).
- **`git push` times out on large commits**: run `git -c http.postBuffer=524288000 push`.
