source(file.path(getwd(), "..", "..", "merge_helpers.R"))

test_that("source_dbs and source_tables are defined by the helpers module", {
  expect_true(is.character(source_dbs) && length(source_dbs) > 0)
  expect_true(is.list(source_tables))
})

test_that("every source DB has a source_tables entry (two-list gotcha guard)", {
  missing <- setdiff(source_dbs, names(source_tables))
  expect_identical(missing, character(0))
})

test_that("no source_tables entry references a DB absent from source_dbs", {
  extra <- setdiff(names(source_tables), source_dbs)
  expect_identical(extra, character(0))
})

test_that("cran-coverage.db is registered in both merger lists", {
  expect_true("cran-coverage.db" %in% source_dbs)
  expect_equal(
    tables_to_merge_from("cran-coverage.db", source_tables),
    c("coverage_summary", "coverage_file", "coverage_function", "data_dictionary")
  )
})

test_that("r-base.db brings its tables, which no other source has", {
  t <- tables_to_merge_from("r-base.db", source_tables)
  expect_true(all(c("rbase_packages", "rbase_commits", "rbase_commit_credits", "rbase_functions") %in% t))
  expect_false("rbase_read_state" %in% t)
  others <- unlist(source_tables[setdiff(names(source_tables), "r-base.db")])
  # The dictionary is the one name every source may bring.
  expect_equal(intersect(t, others), "data_dictionary")
  expect_true("r-base.db" %in% source_dbs)
})

test_that("r-base.db merges exactly the 22 tables, and keeps pipeline state out", {
  t <- setdiff(tables_to_merge_from("r-base.db", source_tables), "data_dictionary")
  expect_length(t, 22L)
  expect_false(anyDuplicated(t) > 0L)
  expect_true(all(startsWith(t, "rbase_")))
  # Pipeline state, and the row sketches every source keeps out.
  expect_false(any(c("rbase_read_state", "rbase_attached", "rbase_offered", "rbase_core_listed", "rbase_line_rules", "rbase_dataset_sketches") %in% t))
})

test_that("the merge workflow downloads r-base from its current release", {
  yml <- readLines(file.path(getwd(), "..", "..", "..", ".github", "workflows", "merge.yml"))
  expect_true(any(grepl("repo_db_map[r-base]=r-base.db", yml, fixed = TRUE)))
  loop <- grep("^\\s*for repo in ", yml, value = TRUE)
  expect_true(any(grepl(" r-base ", loop, fixed = TRUE)))
  rolling <- grep("|cran-task-views)", yml, value = TRUE, fixed = TRUE)
  expect_true(any(grepl("|r-base|", rolling, fixed = TRUE)))
})

test_that("r-base is tracked on the freshness page and the scheduler runs it", {
  cfg <- Filter(function(c) c$name == "r-base", pipeline_config())
  expect_length(cfg, 1L)
  expect_equal(cfg[[1]]$repo, "r-observatory/r-base")
  expect_equal(cfg[[1]]$db_filename, "r-base.db")
  expect_true(isTRUE(cfg[[1]]$rolling) && isTRUE(cfg[[1]]$manifest))
  sched <- readLines(file.path(getwd(), "..", "..", "..", "ops", "scheduler", "schedule.txt"))
  expect_true(any(grepl("^0 6 \\* \\* \\*\\s+r-base\\s+update\\.yml", sched)))
})

test_that("code-metrics DBs expose summary, api_history and detail tables", {
  expect_equal(
    tables_to_merge_from("cran-code-metrics.db", source_tables),
    c("cran_code_summary", "cran_api_history", "cran_functions", "cran_call_edges", "cran_external_calls", "cran_code_churn", "cran_archived_meta", "cran_author_package_span", "cran_vignettes", "cran_description_fields", "cran_release_notes", "data_dictionary")
  )
  expect_equal(
    tables_to_merge_from("bioc-code-metrics.db", source_tables),
    c("bioc_code_summary", "bioc_api_history", "bioc_functions", "bioc_call_edges", "bioc_external_calls", "bioc_code_churn", "bioc_description_fields", "bioc_release_notes", "bioc_release_versions", "data_dictionary")
  )
})

test_that("dataset row_sketch tables stay out of observatory.db", {
  expect_false("cran_dataset_sketches" %in% tables_to_merge_from("cran-data-metrics.db", source_tables))
  expect_false("bioc_dataset_sketches" %in% tables_to_merge_from("bioc-data-metrics.db", source_tables))
})

test_that("code-metrics DBs carry code tables (plus cran archived metadata) after the split", {
  # cran-code-metrics also parses each archived DESCRIPTION, so it ships the
  # cran_archived_meta table that powers removed-package detail pages.
  expect_equal(
    tables_to_merge_from("cran-code-metrics.db", source_tables),
    c("cran_code_summary", "cran_api_history", "cran_functions", "cran_call_edges", "cran_external_calls", "cran_code_churn", "cran_archived_meta", "cran_author_package_span", "cran_vignettes", "cran_description_fields", "cran_release_notes", "data_dictionary")
  )
  expect_equal(
    tables_to_merge_from("bioc-code-metrics.db", source_tables),
    c("bioc_code_summary", "bioc_api_history", "bioc_functions", "bioc_call_edges", "bioc_external_calls", "bioc_code_churn", "bioc_description_fields", "bioc_release_notes", "bioc_release_versions", "data_dictionary")
  )
  expect_false(any(c("bioc_description_history", "bioc_release_notes_history", "bioc_release_text_versions") %in%
                   tables_to_merge_from("bioc-code-metrics.db", source_tables)))
})

test_that("data-metrics DBs are registered and carry only dataset tables", {
  expect_true("cran-data-metrics.db" %in% source_dbs)
  expect_true("bioc-data-metrics.db" %in% source_dbs)
  expect_equal(
    tables_to_merge_from("cran-data-metrics.db", source_tables),
    c("cran_datasets", "cran_dataset_versions", "cran_dataset_contents", "data_dictionary")
  )
  expect_equal(
    tables_to_merge_from("bioc-data-metrics.db", source_tables),
    c("bioc_datasets", "bioc_dataset_versions", "bioc_dataset_contents", "data_dictionary")
  )
})

test_that("sketch tables never enter observatory.db from either DB", {
  expect_false("cran_dataset_sketches" %in% tables_to_merge_from("cran-data-metrics.db", source_tables))
  expect_false("bioc_dataset_sketches" %in% tables_to_merge_from("bioc-data-metrics.db", source_tables))
})

test_that("the name-authority tables are copied into observatory.db", {
  expect_true("cran_names_all" %in% tables_to_merge_from("cran-archive.db", source_tables))
  expect_true("bioc_names_all" %in% tables_to_merge_from("bioconductor-metadata.db", source_tables))
})

test_that("cran-archive exposes archive, events, name authority, history, lineage and tarballs", {
  expect_true("cran-archive.db" %in% source_dbs)
  expect_equal(
    tables_to_merge_from("cran-archive.db", source_tables),
    c("cran_archive", "cran_archive_events", "cran_names_all", "cran_archive_history",
      "cran_archive_lineage", "cran_archive_action_counts", "cran_tarballs", "data_dictionary")
  )
})

test_that("the merge workflow downloads cran-coverage", {
  yml <- readLines(file.path(getwd(), "..", "..", "..",
                             ".github", "workflows", "merge.yml"))
  expect_true(any(grepl("cran-coverage", yml)))
})

test_that("vcs-signals is registered in both merger lists", {
  expect_true("vcs-signals-summary.db" %in% source_dbs)
  expect_equal(
    tables_to_merge_from("vcs-signals-summary.db", source_tables),
    c("vcs_signals_summary", "vcs_ai_signals", "vcs_dev_tooling",
      "vcs_ai_models", "vcs_ai_rule_inventory", "vcs_ai_silent_channels",
      "repo_package_links", "vcs_dev_tooling_rules",
      "vcs_ai_search_coverage", "vcs_ai_review_signals", "vcs_ai_outside_prs",
      "vcs_ai_ruleset_history", "vcs_repo_owner",
      "vcs_pr_quarterly", "vcs_pr_coverage", "vcs_repo_name_history", "data_dictionary")
  )
})

test_that("the weekly read state, account counts and search log stay in vcs-signals", {
  # The next run depends on them and no page reads them.
  allow <- tables_to_merge_from("vcs-signals-summary.db", source_tables)
  expect_false(any(c("vcs_ai_repo_reads", "vcs_ai_account_counts", "vcs_ai_search_log") %in% allow))
})

test_that("the merge workflow downloads vcs-signals", {
  yml <- readLines(file.path(getwd(), "..", "..", "..",
                             ".github", "workflows", "merge.yml"))
  expect_true(any(grepl("vcs-signals", yml)))
})

test_that("the merge workflow downloads the split code and data metrics DBs", {
  yml <- readLines(file.path(getwd(), "..", "..", "..",
                             ".github", "workflows", "merge.yml"))
  joined <- paste(yml, collapse = "\n")
  expect_true(grepl("cran-data-metrics.db", joined, fixed = TRUE))
  expect_true(grepl("bioc-data-metrics.db", joined, fixed = TRUE))
  # Dated-tag discovery, not the rolling "current" tag, for the metrics repos.
  expect_true(grepl("code-", joined, fixed = TRUE))
  expect_true(grepl("data-", joined, fixed = TRUE))
})

test_that("cran-task-views is registered in both merger lists", {
  expect_true("cran-task-views.db" %in% source_dbs)
  expect_equal(
    tables_to_merge_from("cran-task-views.db", source_tables),
    c("cran_task_views", "cran_task_view_events", "cran_task_view_membership", "data_dictionary")
  )
})

test_that("osv-advisories is registered in both merger lists, ahead of cran-task-views", {
  expect_true("osv-advisories.db" %in% source_dbs)
  expect_lt(match("osv-advisories.db", source_dbs), match("cran-task-views.db", source_dbs))
  expect_equal(tail(source_dbs, 1), "cran-task-views.db")
  expect_equal(
    tables_to_merge_from("osv-advisories.db", source_tables),
    c("advisories", "advisory_ranges", "advisory_affected_versions",
      "advisory_upstream", "advisory_history", "advisory_meta", "data_dictionary")
  )
})

test_that("the merge workflow downloads osv-advisories from its current release", {
  yml <- readLines(file.path(getwd(), "..", "..", "..", ".github", "workflows", "merge.yml"))
  expect_true(any(grepl("repo_db_map[osv-advisories]=osv-advisories.db", yml, fixed = TRUE)))
  loop <- grep("^\\s*for repo in ", yml, value = TRUE)
  expect_true(any(grepl(" osv-advisories ", loop, fixed = TRUE)))
  rolling <- grep("|cran-task-views)", yml, value = TRUE, fixed = TRUE)
  expect_true(any(grepl("|osv-advisories|", rolling, fixed = TRUE)))
})

test_that("cran-subjects is registered in both merger lists, ahead of cran-task-views", {
  expect_true("cran-subjects.db" %in% source_dbs)
  expect_lt(match("cran-subjects.db", source_dbs), match("cran-task-views.db", source_dbs))
  expect_equal(tail(source_dbs, 1), "cran-task-views.db")
  expect_equal(
    tables_to_merge_from("cran-subjects.db", source_tables),
    c("subjects", "subject_members", "subject_task_views",
      "collections", "collection_members", "collection_mentions", "data_dictionary")
  )
})

test_that("the merge workflow downloads cran-subjects from its current release", {
  yml <- readLines(file.path(getwd(), "..", "..", "..", ".github", "workflows", "merge.yml"))
  expect_true(any(grepl("repo_db_map[cran-subjects]=cran-subjects.db", yml, fixed = TRUE)))
  loop <- grep("^\\s*for repo in ", yml, value = TRUE)
  expect_true(any(grepl(" cran-subjects ", loop, fixed = TRUE)))
  rolling <- grep("|cran-task-views)", yml, value = TRUE, fixed = TRUE)
  expect_true(any(grepl("|cran-subjects|", rolling, fixed = TRUE)))
})

test_that("the merge workflow downloads cran-task-views", {
  yml <- readLines(file.path(getwd(), "..", "..", "..",
                             ".github", "workflows", "merge.yml"))
  expect_true(any(grepl("cran-task-views", yml)))
})

test_that("missing_expected_tables flags a dropped table only when the source was present", {
  expect_identical(missing_expected_tables(FALSE, c("a", "b"), c("a")), character(0))
  expect_identical(missing_expected_tables(TRUE,  c("a", "b"), c("a")), "b")
  expect_identical(missing_expected_tables(TRUE,  c("a", "b"), c("a", "b")), character(0))
})

test_that("an allowlisted table absent from a source is skipped, not an error", {
  # The three new vcs tables will not exist in the published asset until the
  # producer has run once with them. The merge must tolerate that rather than
  # redden every daily run in the meantime.
  allow <- tables_to_merge_from("vcs-signals-summary.db", source_tables)
  present <- c("vcs_signals_summary", "vcs_ai_signals")   # an older asset
  expect_equal(intersect(present, allow), present)
  expect_true(length(setdiff(allow, present)) > 0)        # the rest simply do not copy
})


test_that("the vignette table is carried, because only it names the vignettes", {
  # cran_code_summary carries n_vignettes, so a page can say how many without
  # this table. Naming them, saying what they render to, or saying who wrote
  # them needs the rows themselves.
  allow <- tables_to_merge_from("cran-code-metrics.db", source_tables)
  expect_true("cran_vignettes" %in% allow)
})

test_that("the per-version DESCRIPTION and release notes history stays in the pipelines", {
  # One uncapped row per analysed version; observatory.db takes the latest-only tables.
  history <- c("description_history", "release_notes_history", "release_text_versions")
  expect_false(any(paste0("cran_", history) %in% tables_to_merge_from("cran-code-metrics.db", source_tables)))
  expect_false(any(paste0("bioc_", history) %in% tables_to_merge_from("bioc-code-metrics.db", source_tables)))
  expect_false("cran-release-text.db" %in% source_dbs)
})

test_that("the Bioconductor catalogue carries its vignette list, build and VIEWS episodes and package checksums", {
  expect_equal(
    tables_to_merge_from("bioconductor-metadata.db", source_tables),
    c("bioc_packages", "bioc_authors", "bioc_releases", "bioc_view_edges",
      "bioc_names_all", "bioc_vignettes",
      "bioc_build_reports", "bioc_build_status_history", "bioc_views_history",
      "bioc_package_checksums", "data_dictionary")
  )
})

test_that("autoobs brings its run record and leaves the raw counters behind", {
  # The run record tells an unaggregated day from a zero. The counters and the
  # day ledger stay in the pipeline's own assets.
  allow <- tables_to_merge_from("autoobs-downloads-summary.db", source_tables)
  expect_equal(allow, c("autoobs_downloads_summary", "autoobs_runs", "data_dictionary"))
  expect_false(any(c("autoobs_counters", "autoobs_days") %in% allow))
})

test_that("feed.db, metadata.db and queue.db stay whole sources", {
  # Every table they publish is merged, so a new producer table such as
  # queue_archive_episodes or cran_maintainer_bounces arrives with no edit
  # here. An allowlist on one of them would drop whatever it forgot to name.
  for (src in c("feed.db", "metadata.db", "queue.db")) {
    expect_true(src %in% names(source_tables), info = src)
    expect_null(tables_to_merge_from(src, source_tables), info = src)
  }
})

test_that("no two sources are allowed to share a table name today", {
  # v2026-09-30 carries 82 source tables and no name twice. A new overlap is a
  # decision written into allowed_table_overlaps, never a surprise. The one
  # there is: every source may bring data_dictionary, which the merge joins.
  expect_equal(allowed_table_overlaps, list(data_dictionary = source_dbs))
})

test_that("every allowlist takes the source's data_dictionary", {
  for (src in names(source_tables)) {
    allow <- source_tables[[src]]
    if (!is.null(allow)) expect_true("data_dictionary" %in% allow, info = src)
  }
})
