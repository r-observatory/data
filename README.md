# R Observatory Data

One SQLite database with everything [R Observatory](https://observe.rstats.dev) collects about R packages: CRAN and Bioconductor metadata, checks, downloads from eight channels, the CRAN incoming queue, archivals, code metrics, datasets, test coverage, source repositories, security advisories, and R's own releases. Each day a merge joins the databases of 21 pipelines, one repository each, into `observatory.db` and publishes it here as a GitHub release.

## Data Access

Each release holds `observatory.db.zst`: the database compressed with [zstd](https://facebook.github.io/zstd/). Once a pipeline describes its columns, the release also holds [`data-dictionary.csv`](#what-a-column-means). Decompress the database before you open it. On 2026-12-24 it was 850 MB to download and 5.5 GB as a database.

If you need one subject only, the pipeline's own repository has a much smaller file. See [Tables](#tables) for which table comes from where.

### CLI

```bash
gh release download --repo r-observatory/data --pattern "observatory.db.zst"
zstd -d observatory.db.zst    # writes observatory.db
sqlite3 observatory.db "SELECT name, version FROM packages LIMIT 5"
```

Without `gh`:

```bash
curl -LO https://github.com/r-observatory/data/releases/latest/download/observatory.db.zst
```

### R

```r
options(timeout = 3600)  # the default of 60 seconds is too short for this file
download.file(
  "https://github.com/r-observatory/data/releases/latest/download/observatory.db.zst",
  "observatory.db.zst", mode = "wb"
)

# R 4.5.0 or later, built with zstd support
src <- zstdfile("observatory.db.zst", "rb")
dst <- file("observatory.db", "wb")
while (length(chunk <- readBin(src, "raw", 1e7)) > 0) writeBin(chunk, dst)
close(src)
close(dst)

library(DBI)
con <- dbConnect(RSQLite::SQLite(), "observatory.db")
dbListTables(con)
```

On an older R, decompress with the `zstd` command: `system2("zstd", c("-d", "observatory.db.zst"))`.

### Python

```python
import shutil
import sqlite3
import urllib.request
from compression import zstd  # Python 3.14+; on older versions use the zstandard package

urllib.request.urlretrieve(
    "https://github.com/r-observatory/data/releases/latest/download/observatory.db.zst",
    "observatory.db.zst",
)
with zstd.open("observatory.db.zst") as src, open("observatory.db", "wb") as dst:
    shutil.copyfileobj(src, dst)

con = sqlite3.connect("observatory.db")
print(con.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall())
```

### An earlier day

Releases are tagged by day, `vYYYY-MM-DD`, from `v2026-03-09`, and are kept. Give the tag to get that day's database: `gh release download v2026-12-24 --repo r-observatory/data --pattern "observatory.db*"`. Releases up to `v2026-07-14` hold a plain `observatory.db`, later ones `observatory.db.zst`. Some days have no release, among them 2026-04-07 to 2026-05-25, and `v2026-03-14` has no file.

## Example Queries (R)

### Search packages

```r
# Full-text search over name, title, description and maintainer, best match first
dbGetQuery(con, "
  SELECT name, title
  FROM packages_fts
  WHERE packages_fts MATCH 'bayesian regression'
  ORDER BY rank
  LIMIT 10
")
```

### Most downloaded packages

```r
dbGetQuery(con, "
  SELECT p.name, p.title, d.total_30d, d.rank_30d
  FROM packages p
  JOIN downloads_summary d ON d.package = p.name
  ORDER BY d.rank_30d LIMIT 20
")
```

### Check results of a package

```r
dbGetQuery(con, "
  SELECT flavor, status, version
  FROM cran_check_results
  WHERE package = 'dplyr'
")
```

### Recent changes on CRAN

```r
dbGetQuery(con, "
  SELECT package, version, event_type, detected_at
  FROM package_versions
  ORDER BY detected_at DESC LIMIT 20
")
```

## What a column means

The `data_dictionary` table holds one row per column: `table_name`, `column_name`, `description`, `unit`, `null_means` (what an empty value says) and `source`. A row with an empty `column_name` describes the table. The same rows are in `data-dictionary.csv`, which opens without the database.

```r
dbGetQuery(con, "
  SELECT column_name, description, unit, null_means
  FROM data_dictionary
  WHERE table_name = 'r_versions'
")
```

Each pipeline writes the text for its own tables, and not all do yet. The release notes count the columns without a description. A release in which no pipeline brings one has neither the table nor the file.

## Tables

Grouped by the pipeline they come from, with the key of each. "No key" means the table declares none. The pipeline's repository says more about its tables.

### [cran-feed](https://github.com/r-observatory/cran-feed): packages on CRAN, every 6 hours

- **packages**: One row per package on CRAN now. Key `name`.
- **package_versions**: Log of packages added, updated and removed (`event_type`). Key `id`.
- **package_version_history**: One row per release, with its date and the size of its compressed tarball. Key `package`, `version`.
- **reverse_dependencies**: Which package depends on which, and how (`type`). Key `package`, `rev_package`, `type`.
- **version_history_backfill**: The packages whose CRAN archive has been read into `package_version_history`. Key `package`.
- **version_history_backfill_state**: State of that backfill. Key `key`.

### [cran-metadata](https://github.com/r-observatory/cran-metadata): checks, authors, links, daily at 06:00 UTC

- **cran_check_results**: CRAN's check status today, per package and flavor. Key `package`, `flavor`.
- **cran_check_details**: The output of today's checks that were not OK. Key `id`.
- **cran_check_issues**: CRAN's additional issues, such as valgrind or gcc-ASAN, with a link. Key `id`.
- **check_status_history**: One row each time a package's worst check status changed. Key `id`.
- **cran_check_deadlines**: Each deadline CRAN gave a package to fix its checks, and how it ended. Key `package`, `episode_seq`.
- **cran_maintainer_bounces**: Each period in which CRAN marked its email to the maintainer as undeliverable. Key `package`, `episode_seq`.
- **authors**: One row per person per current package, from `Authors@R`. Key `id`.
- **packages_enrichment**: The URL and BugReports fields. Key `name`.
- **package_news**: The newest NEWS section of the first 200 packages in CRAN's list only. Use `cran_release_notes` instead. Key `id`.
- **removal_reasons**: Empty. A removal's reason is in `package_versions` and `cran_archive_history`. Key `package`.

### Downloads

One summary table per channel. The daily or monthly counts are in the channel's own repository.

- **downloads_summary**: The Posit (RStudio) CRAN mirror, from [cran-downloads](https://github.com/r-observatory/cran-downloads), daily at 07:00 UTC. Key `package`.
- **bioc_downloads_summary**: Bioconductor, from [bioconductor-downloads](https://github.com/r-observatory/bioconductor-downloads), daily at 06:00 UTC, monthly counts. Key `package`, `category`.
- **r2u_downloads_summary**: r2u, from [r2u-downloads](https://github.com/r-observatory/r2u-downloads), daily at 06:00 UTC, new counts about once a month. Key `package`.
- **conda_forge_downloads_summary**: conda-forge, from [conda-forge-downloads](https://github.com/r-observatory/conda-forge-downloads), daily at 05:00 UTC. Key `package`.
- **bioconda_downloads_summary**: Bioconda, from [bioconda-downloads](https://github.com/r-observatory/bioconda-downloads), daily at 05:15 UTC. Key `package`.
- **autoobs_downloads_summary**: openSUSE autoCRAN, from [autoobs-downloads](https://github.com/r-observatory/autoobs-downloads), daily at 04:00 UTC. Key `package`.
- **autoobs_runs**: One row per run of that pipeline: what was asked of openSUSE's MirrorCache and what came back. Key `run_id`.
- **copr_downloads_summary**: Fedora COPR `iucar/cran`, from [copr-downloads](https://github.com/r-observatory/copr-downloads), daily at 05:30 UTC. One row per Fedora release and architecture, not per package. Key `chroot`.
- **c2d4u_downloads_summary**: The c2d4u PPAs for Ubuntu, from [c2d4u-downloads](https://github.com/r-observatory/c2d4u-downloads), on the 3rd of each month. Key `package`.

### [cran-queue](https://github.com/r-observatory/cran-queue): CRAN's incoming queue, hourly

- **queue_snapshots**: One row per package per folder per reading, from 2020-09-12. Key `id`.
- **queue_scrapes**: One row per reading, with how many packages it found. Key `snapshot_time`.
- **queue_folder_reads**: Whether each reading got each folder, from 2026-10-01. Key `snapshot_time`, `folder`.
- **queue_history_daily**: Packages per folder per day. Key `date`, `folder`.
- **queue_submissions**: One row per submitted version: when it was first and last seen, and in which folder last. Key `package`, `version`.
- **queue_stats**: `queue_snapshots` rows per month and folder, so a package counts once for every reading it was in. Key `month`, `folder`.
- **queue_archive_episodes**: Files seen in CRAN's `incoming/archive/` folder, read once a day. Key `package`, `version`, `mtime`.
- **queue_archive_reads**: One row per reading of that folder. Key `read_at`.

### [cran-archive](https://github.com/r-observatory/cran-archive): packages removed from CRAN, daily at 05:00 UTC

- **cran_archive**: One row per package archived now, with the date and CRAN's reason. Key `package`.
- **cran_archive_history**: One row per time a package was archived, and when it came back. Key `package`, `episode_seq`.
- **cran_archive_events**: The releases and the archiving of each package that is archived now. No key.
- **cran_archive_lineage**: What CRAN's own notes say happened to a package: archived, unarchived, orphaned, removed, renamed, replaced. Key `package`, `seq`.
- **cran_archive_action_counts**: How often each of those occurs. Key `action`.
- **cran_names_all**: Every CRAN package name, current (`live`) or archived. Key `name_lower`.
- **cran_tarballs**: One row per source tarball, with its size, date and checksums. A replaced file is a new `revision`. Key `package`, `version`, `revision`.

### [cran-task-views](https://github.com/r-observatory/cran-task-views): CRAN task views, daily at 06:00 UTC

- **cran_task_views**: One row per task view, retired ones included. Key `name`.
- **cran_task_view_membership**: Which packages are or were in which view. Key `view`, `package`.
- **cran_task_view_events**: Log of packages added to and removed from views, and of changes to a view's core packages, from 2005. No key.

### [cran-subjects](https://github.com/r-observatory/cran-subjects): subjects and collections of CRAN packages, daily at 05:30 UTC

- **subjects**: Groups of packages found from their text, topics and dependencies. Only `named` and `judged` ones are published on the site. Key `subject_id`.
- **subject_members**: The packages in each subject, and why. Former members have a `left` date. Key `subject_id`, `package`.
- **subject_task_views**: The task views that overlap a subject. No key.
- **collections**: Sets of packages a community declared itself, such as the tidyverse. Key `collection_id`.
- **collection_members**: The packages in each collection. Key `collection_id`, `package`.
- **collection_mentions**: Packages that name a collection without being in it. Key `collection_id`, `package`, `source`.

### [cran-code-metrics](https://github.com/r-observatory/cran-code-metrics): the code of CRAN packages, daily at 04:00, 10:00 and 16:00 UTC

Current and archived packages.

- **cran_code_summary**: One row per package version, one column per metric. No key; indexed on `package`, `version`.
- **cran_api_history**: Names exported and no longer exported, per version. No key.
- **cran_code_churn**: Lines added and deleted per file, per version. No key.
- **cran_functions**: One row per function in the latest analysed version. No key.
- **cran_call_edges**: Which function calls which in the latest analysed version. No key.
- **cran_external_calls**: Which functions of which other packages the latest analysed version calls, and how often. No key. Empty for packages not read again since the end of December 2026.
- **cran_vignettes**: One row per vignette per version. No key.
- **cran_description_fields**: Selected DESCRIPTION fields of the latest analysed version. Key `package`, `field`.
- **cran_release_notes**: The NEWS section of the latest analysed version, where one was found. Key `package`.
- **cran_archived_meta**: Title, authors, licence and dependencies of archived packages. Key `package`.
- **cran_author_package_span**: The first and last version of a package that lists an author. Key `author_key`, `package`.
- **cran_datasets**: One row per dataset in a package. Key `package`, `name`.
- **cran_dataset_versions**: One row per dataset per version, linked to its content by `content_id`. Key `package`, `name`, `version`.
- **cran_dataset_contents**: One row per distinct content, with its shape and fingerprints. Key `content_id`.

### [bioc-code-metrics](https://github.com/r-observatory/bioc-code-metrics): the code of Bioconductor packages, daily at 04:00 UTC

As for CRAN, but for every Bioconductor release: `version` in these tables is the Bioconductor release, such as `3.24`.

- **bioc_code_summary**: One row per package per release, one column per metric. No key; indexed on `package`, `version`.
- **bioc_release_versions**: The package's own version in each release. Key `package`, `version`.
- **bioc_api_history**: Names exported and no longer exported, per release. No key.
- **bioc_code_churn**: Lines added and deleted per file, per release. No key.
- **bioc_functions**: One row per function per release. No key.
- **bioc_call_edges**: Which function calls which, per release. No key.
- **bioc_external_calls**: Which functions of which other packages the latest analysed release calls, and how often. No key. Empty for packages not read again since the end of December 2026.
- **bioc_description_fields**: Selected DESCRIPTION fields of the latest analysed release. Key `package`, `field`.
- **bioc_release_notes**: The NEWS section of the latest analysed release, where one was found. Key `package`.
- **bioc_datasets**: One row per dataset in a package. Key `package`, `name`.
- **bioc_dataset_versions**: One row per dataset per release, linked to its content by `content_id`. Key `package`, `name`, `version`.
- **bioc_dataset_contents**: One row per distinct content, with its shape and fingerprints. Key `content_id`.

### [bioconductor-metadata](https://github.com/r-observatory/bioconductor-metadata): the Bioconductor catalogue, daily at 06:00 UTC

- **bioc_packages**: One row per package, past ones included (`in_current`, `in_devel`). Key `name`.
- **bioc_authors**: One row per person per package, from `Authors@R`. No key.
- **bioc_releases**: Bioconductor's releases, with their dates and R versions. Key `version`.
- **bioc_names_all**: Every Bioconductor package name, current (`live`) or `archived`. Key `name_lower`.
- **bioc_view_edges**: The biocViews tree of each release, as parent and child. No key.
- **bioc_vignettes**: The vignettes of the current release, with links. Key `package`, `seq`.
- **bioc_views_history**: Changes to a package's version, date, status and files in Bioconductor's VIEWS files. Key `package`, `field`, `episode_seq`.
- **bioc_build_reports**: One row per build report read. Key `bioc_version`, `repo`, `report_at`.
- **bioc_build_status_history**: How long each package kept each build and check status, per machine and stage. Key `package`, `bioc_version`, `repo`, `node`, `stage`, `episode_seq`.
- **bioc_package_checksums**: The version and MD5 sum of each package in each release. Key `release`, `repository`, `package`.

### [cran-coverage](https://github.com/r-observatory/cran-coverage): test coverage measured with covr, every 6 hours

- **coverage_summary**: One row per package version measured, with the outcome (`covr_status`) and the versions of R and covr used. No key.
- **coverage_file**: Coverage per file. No key.
- **coverage_function**: Coverage per function. No key.

### [vcs-signals](https://github.com/r-observatory/vcs-signals): the repositories packages are developed in, daily at 06:30 UTC, files and AI tools weekly

- **vcs_signals_summary**: One row per current package with a known repository: stars, forks, issues, commits, releases. `origin` is `cran` or `bioc`. Key `package`, `origin`.
- **repo_package_links**: Every link from a package to a repository seen so far, archived packages included. Key `repo_id`, `package`, `origin`.
- **vcs_repo_owner**: The current owner and name of each GitHub repository. Key `repo_id`.
- **vcs_repo_name_history**: Renames and transfers of GitHub repositories. Key `node_id`, `episode_seq`.
- **vcs_dev_tooling**: Which CI, lint, documentation and community files a repository has. Key `repo_id`.
- **vcs_dev_tooling_rules**: What each column of `vcs_dev_tooling` means. Key `col`.
- **vcs_ai_signals**: Traces of AI coding tools, per repository and tool. Key `repo_id`, `tool`.
- **vcs_ai_models**: The models named in those traces. Key `repo_id`, `tool`, `provider`, `family`, `version`, `context_window`.
- **vcs_ai_review_signals**: Traces of AI review tools, kept apart from tools that write code. Key `repo_id`, `tool`.
- **vcs_ai_outside_prs**: Pull requests an AI tool wrote or opened for someone outside the project. Key `repo_id`, `pr_number`, `tool`.
- **vcs_ai_rule_inventory**: Which tools each kind of evidence can find. Key `tier`, `tool`.
- **vcs_ai_silent_channels**: The rules that found nothing anywhere, and why if known. Key `tier`, `tool`.
- **vcs_ai_search_coverage**: How many repositories each commit search has covered. Key `rule_key`.
- **vcs_ai_ruleset_history**: When each set of rules was first published. Key `ruleset_version`.

### [osv-advisories](https://github.com/r-observatory/osv-advisories): security advisories from OSV, daily at 06:00 UTC

- **advisories**: One row per advisory. Key `id`.
- **advisory_ranges**: The version ranges it affects, as OSV states them. No key.
- **advisory_affected_versions**: The released versions in those ranges. Key `advisory_id`, `package`, `version`.
- **advisory_upstream**: The CVSS rating of each upstream id the advisory names. No key.
- **advisory_history**: One row per change to an advisory. Key `advisory_id`, `modified`.
- **advisory_meta**: When OSV was read, and with what. Key `key`.

### [r-base](https://github.com/r-observatory/r-base): R itself, daily at 06:00 UTC

In the code and dataset tables, `version` is the R version the package was read at.

- **rbase_releases**: One row per R release. Key `r_version`.
- **rbase_packages**: One row per base package that ships with R, as of its newest release. `attached = 1` marks a package R attaches at start-up. Key `name`.
- **rbase_package_releases**: One row per base package per R release, from that release's DESCRIPTION. Key `package`, `r_version`.
- **rbase_recommended**: Which recommended packages a release ships. Key `r_version`, `package`.
- **rbase_core_members**: R Core members, past and present, with the first R release that lists each of them. No key.
- **rbase_authors**: The authors the packages' DESCRIPTION files credit. No key.
- **rbase_accounts**: The accounts in R's commit log and the person behind each, where that is known. `shared = 1` marks an account that is no single person's. Key `account`.
- **rbase_commits**: One row per commit to the main branch (trunk) of R's sources. Commits to release branches are not included. Key `revision`.
- **rbase_commit_packages**: The packages a commit touched. Key `revision`, `package`.
- **rbase_commit_credits**: People from outside R Core whom a commit's first line credits, such as after "thanks to". Many commits that use somebody's patch name nobody. Key `revision`, `name`.
- **rbase_code_summary**: One row per package per R release, one column per metric. No key; indexed on `package`, `version`.
- **rbase_api_history**: Functions exported and no longer exported, per R release. No key.
- **rbase_functions**: One row per function per R release. No key.
- **rbase_call_edges**: Which function calls which, per R release. No key.
- **rbase_datasets**: One row per dataset in a package. Key `package`, `name`.
- **rbase_dataset_versions**: One row per dataset per R release, linked to its content by `content_id`. Key `package`, `name`, `version`.
- **rbase_dataset_contents**: One row per distinct content, with its shape and fingerprints. Key `content_id`.
- **rbase_code_churn**, **rbase_description_fields**, **rbase_release_notes**: Always empty for R. They exist so that code written for the CRAN and Bioconductor tables runs on these too.

### Made by the merge

- **pipeline_metadata**: One row per pipeline: when it last ran and last changed, and how far its data goes. Key `pipeline`.
- **packages_fts**: Full-text index over `packages` (FTS5, porter stemming). The `packages_fts_*` tables are its internals.
- **copr_packages**: The CRAN packages built in Fedora COPR `iucar/cran`, read from COPR on the day of the merge. Key `name`.
- **r_versions**: R versions and their release dates, from the [r-hub API](https://api.r-hub.io/rversions/r-versions). Key `version`.
- **data_dictionary**: [What each table and column means](#what-a-column-means), joined from the pipelines. Key `table_name`, `column_name`.

## Updates

One release a day, normally between about 18:30 UTC and midnight. The merge waits for the day's pipelines, and a day can be skipped. A second merge on one day replaces that day's release.

To see how fresh a database is:

- The tag is the day of the merge, and the [release notes](https://github.com/r-observatory/data/releases/latest) list each source, whether it merged, and the rows in every table.
- `pipeline_metadata` has a row per pipeline. `data_through` is the last day or month its data covers, where the pipeline states one:

```r
dbGetQuery(con, "
  SELECT pipeline, data_through, last_changed, last_checked
  FROM pipeline_metadata
")
```

- The site lists the [last change of each source](https://observe.rstats.dev/about#sources).

## Good to know

- **A table can be missing.** The database is built anew each day. If a source could not be read, that release lacks its tables. The release notes say so.
- **`packages` holds current packages only.** Archived ones are in `cran_archive` and `cran_archived_meta`.
- **Download counts of different channels do not compare.** Each counts its own thing over its own period: conda-forge and Bioconda, for example, end weeks earlier than CRAN. Look at `data_through`, and read the channel's README before you add figures up.
- **`trend`** in the download tables is a change in percent, not a slope.
- **`authors` and `bioc_authors` lack packages without `Authors@R`**, about 3,000 on CRAN. For Bioconductor, `bioc_packages.author_text` has the plain text.
- **`package_version_history` is not complete** for older releases. `cran_tarballs` has every source tarball CRAN lists.
- **`removal_reason` in `package_versions`** is CRAN's own, from the `cran_archive_history` episode nearest the removal within 7 days. With no such episode it reads "no longer on CRAN".
- **`cran_functions`, `cran_call_edges` and `cran_external_calls` hold one version per package**, and `bioc_external_calls` one release. The Bioconductor and R tables for functions and call edges have all releases.
- **`exports_added` and `exports_removed`** are JSON arrays. In `rbase_api_history`, `[]` means compared and none, and NULL means not compared; the [r-base README](https://github.com/r-observatory/r-base#exports) says when.
- **Coverage from covr 3 and covr 4 does not compare**: covr 4 counts more strictly. `covr_version` says which was used.
- **Queue times are UTC**, but `submitted_at` and `mtime` are as CRAN's server shows them, on Vienna time.
- **A `first_seen` can be the day recording began**, not the day a thing began. Some tables mark this with `onset_known = 0` or `first_seen_exact = 0`.

## Citing

[How to cite R Observatory](https://observe.rstats.dev/about#run). Name the release your numbers come from.

## Feedback

Found a bug, a wrong number, or a missing package? Report it at [r-observatory/feedback](https://github.com/r-observatory/feedback/issues/new/choose). All feedback about R Observatory, the site, the data, and the pipelines, is tracked in one place.

## For maintainers

### The merge

`.github/workflows/merge.yml` runs hourly by GitHub's cron, which delivers it one to three times a day, and at half past each hour from 18:30 to 23:30 UTC from the observe.rstats.dev origin ([ops/scheduler](ops/scheduler/README.md)). `scripts/merge_readiness.R` decides whether a run merges. It does not merge before 18:00 UTC, and it stops waiting for late sources at 22:00. `scripts/merge_gate.R` stops the release when `feed.db` or `metadata.db` is missing, corrupt or too small. A torn download, an unreadable part of `queue.db` or missing task view tables stop the merge itself. Any other failed source is published without, and the run is marked failed.

`source_dbs` and `source_tables` in `scripts/merge_helpers.R` list the 23 databases read from the 21 pipelines, and the tables taken from each. `feed.db`, `metadata.db` and `queue.db` are taken whole. A listed table its pipeline does not publish yet copies nothing: today `vcs_pr_quarterly` and `vcs_pr_coverage`. `cran_check_flavors` and `cran_check_flavor_status_history` will come with `metadata.db` once cran-metadata publishes them.

A source may carry a `data_dictionary` table with the six columns above. The merge never copies it as it is: it joins them, keeping only the rows about tables that source brought and columns that are in the database. A dictionary that cannot be read is named in the log and the release notes, and its source still merges. A row with a byte that is not UTF-8 is left out and named in the log. The release is created with the database alone and `data-dictionary.csv` is added to it afterwards, so a failed upload of the file does not cost the release. `dictionary.csv` here describes the tables the merge makes itself; edit it with the code that fills them.

Left out on purpose: the pipelines' own state, such as `rbase_read_state`, `rbase_attached` and `rbase_offered`, and the dataset row sketches (`*_dataset_sketches`).

### History release

The code in `scripts/history/` folds the dated `metadata.db` and `observatory.db` releases into small series, kept as episodes: a value held from `first_seen` to `last_seen`, and `ended_on` is the first snapshot where it no longer held, so a change happened after `last_seen` and by `ended_on`. `extract.R` folds new dated releases into a local `history.db`, `assets.R` builds and checks the files, and `publish.R` uploads them to the prerelease `history` of this repository. It has not been published yet. Once it is, it is never marked Latest, and its assets are added, never replaced or deleted:

- `history-YYYY-MM-DD.db.zst` holds every series, per-flavor check status and check timings included, with `history-YYYY-MM-DD-manifest.json` (sha256, rows per table, and the first and last release folded from each source).
- `history-merge-YYYY-MM-DD.db.zst` holds only the tables observatory.db may merge (check issues, deadline moves, pipeline freshness, the conda-forge, bioconda and Bioconductor download summaries, and the list of releases read), with its own manifest.
