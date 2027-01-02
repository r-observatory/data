# Pure helpers and merge source configuration used by merge.R, extracted so
# they can be unit-tested.

# Null-coalescing operator. Defined here so helpers work when this file is
# sourced directly in tests (pipeline_metadata.R is not loaded in that context).
`%||%` <- function(a, b) if (is.null(a)) b else a

#' Rows for copr_packages from the COPR api_3/monitor payload. Keeps only
#' R-CRAN-<pkg> entries (the CRAN packages built in iucar/cran) and strips the
#' prefix to the CRAN package name. Stable 2-column data.frame even when empty.
copr_rows_from_monitor <- function(mon) {
  pkgs <- mon$packages %||% list()
  names_raw <- vapply(pkgs, function(p) p$name %||% NA_character_, character(1))
  keep <- grepl("^R-CRAN-", names_raw)
  nm <- sub("^R-CRAN-", "", names_raw[keep])
  data.frame(name = nm, name_lower = tolower(nm), stringsAsFactors = FALSE)
}

#' Rows for r_versions from the r-hub rversions list (each element has
#' `version` and an ISO `date`). `released` is the date-only (YYYY-MM-DD).
r_versions_from_list <- function(lst) {
  ver  <- vapply(lst, function(v) v$version %||% NA_character_, character(1))
  date <- vapply(lst, function(v) substr(v$date %||% "", 1, 10), character(1))
  ok <- !is.na(ver) & nzchar(ver) & nzchar(date)
  data.frame(version = ver[ok], released = date[ok], stringsAsFactors = FALSE)
}

#' Decide which tables to ingest from a given source DB.
#'
#' @param source_name basename of the source DB (e.g. "downloads-summary.db")
#' @param config      named list mapping source_name -> character vector of
#'                    table names, or NULL meaning "all tables".
#' @return NULL (all tables) or a character vector of allowed table names.
tables_to_merge_from <- function(source_name, config) {
  if (!source_name %in% names(config)) return(NULL)
  config[[source_name]]
}

# ---------------------------------------------------------------------------
# Source databases to merge, in order.
# source_tables: NULL means "merge all tables"; a character vector means
# "merge only these tables". A listed table the source does not have yet
# copies nothing, so some are named here before their pipeline publishes them.
# data_dictionary, a source's column descriptions, is added to every allowlist
# below. It is never copied as it is: merge_dictionaries() builds the joined one.
# ---------------------------------------------------------------------------
source_dbs <- c(
  "feed.db",
  "metadata.db",
  "downloads-summary.db",
  "r2u-summary.db",
  "autoobs-downloads-summary.db",
  "copr-downloads-summary.db",
  "conda-forge-downloads-summary.db",
  "bioconda-downloads-summary.db",
  "c2d4u-downloads-summary.db",
  "bioconductor-summary.db",
  "queue.db",
  "bioconductor-metadata.db",
  "cran-archive.db",
  "cran-code-metrics.db",
  "cran-data-metrics.db",
  "bioc-code-metrics.db",
  "bioc-data-metrics.db",
  "r-base.db",
  "cran-coverage.db",
  "vcs-signals-summary.db",
  # Kept ahead of cran-task-views, which has always merged last.
  "osv-advisories.db",
  "cran-subjects.db",
  "cran-task-views.db"
)

source_tables <- list(
  "feed.db"                      = NULL,
  # Whole source. cran_maintainer_bounces, cran_check_flavors and
  # cran_check_flavor_status_history arrive once cran-metadata publishes them.
  "metadata.db"                  = NULL,
  "downloads-summary.db"         = c("downloads_summary"),
  "r2u-summary.db"               = c("r2u_downloads_summary"),
  # autoobs_runs tells a day MirrorCache had not aggregated from a zero. The raw
  # counters and the day ledger stay in the pipeline's own assets.
  "autoobs-downloads-summary.db" = c("autoobs_downloads_summary", "autoobs_runs"),
  "copr-downloads-summary.db"    = c("copr_downloads_summary"),
  "conda-forge-downloads-summary.db" = c("conda_forge_downloads_summary"),
  "bioconda-downloads-summary.db"    = c("bioconda_downloads_summary"),
  "c2d4u-downloads-summary.db"    = c("c2d4u_downloads_summary"),
  "bioconductor-summary.db"      = c("bioc_downloads_summary"),
  # Whole source. queue_archive_episodes and queue_archive_reads (the daily read of
  # CRAN's incoming/archive folder) arrive once cran-queue publishes them.
  "queue.db"                     = NULL,
  # bioc_vignettes is the current release's vignette list, one row per file with its link.
  # bioc_build_reports, bioc_build_status_history and bioc_views_history are the daily
  # build report and VIEWS read as episodes; upstream keeps only the latest report.
  # bioc_package_checksums is each release's package version and MD5sum from its PACKAGES files.
  "bioconductor-metadata.db"     = c("bioc_packages", "bioc_authors", "bioc_releases", "bioc_view_edges", "bioc_names_all", "bioc_vignettes",
                                     "bioc_build_reports", "bioc_build_status_history", "bioc_views_history",
                                     "bioc_package_checksums"),
  # cran_tarballs is one row per CRAN source tarball file with its exact size and
  # mtime, so a same-version re-upload is its own revision. The MD5 is filled only
  # for a file seen while it was current.
  "cran-archive.db"              = c("cran_archive", "cran_archive_events", "cran_names_all", "cran_archive_history", "cran_archive_lineage", "cran_archive_action_counts", "cran_tarballs"),
  # Code tables only; dataset tables now live in the *-data-metrics.db sources.
  # The dataset row_sketch table is deliberately EXCLUDED: it is an offline
  # near-duplicate structure that the viewer never queries, so it stays in the
  # source db and does not inflate observatory.db.
  # cran_vignettes is one row per vignette per version: which ones a package
  # ships, what they render to, and who wrote them. The summary's n_vignettes
  # counts the same rows, so a page can show the count without this table and
  # can name the vignettes only with it.
  # *_description_fields and *_release_notes hold the latest analysed version only. The
  # per-version history stays with each pipeline (cran-release-text.db, bioc-code-metrics.db).
  # bioc_release_versions is the one exception: each Bioconductor release's package version.
  "cran-code-metrics.db"         = c("cran_code_summary", "cran_api_history", "cran_functions", "cran_call_edges", "cran_external_calls", "cran_code_churn", "cran_archived_meta", "cran_author_package_span", "cran_vignettes", "cran_description_fields", "cran_release_notes"),
  "cran-data-metrics.db"         = c("cran_datasets", "cran_dataset_versions", "cran_dataset_contents"),
  "bioc-code-metrics.db"         = c("bioc_code_summary", "bioc_api_history", "bioc_functions", "bioc_call_edges", "bioc_external_calls", "bioc_code_churn", "bioc_description_fields", "bioc_release_notes", "bioc_release_versions"),
  "bioc-data-metrics.db"         = c("bioc_datasets", "bioc_dataset_versions", "bioc_dataset_contents"),
  # R itself: its releases, the packages that ship with it, R Core, commits to its
  # sources, and the code and datasets of its own packages. The pipeline's state
  # (rbase_read_state, rbase_attached, rbase_offered, rbase_core_listed, rbase_line_rules) stays out,
  # and so do the dataset row sketches (rbase_dataset_sketches), as for every other source.
  "r-base.db"                    = c("rbase_releases", "rbase_packages", "rbase_package_releases", "rbase_recommended",
                                     "rbase_core_members", "rbase_authors", "rbase_accounts",
                                     "rbase_commits", "rbase_commit_packages", "rbase_commit_credits",
                                     "rbase_commit_lines", "rbase_release_tests",
                                     "rbase_code_summary", "rbase_api_history", "rbase_functions", "rbase_call_edges",
                                     "rbase_code_churn", "rbase_description_fields", "rbase_release_notes",
                                     "rbase_datasets", "rbase_dataset_versions", "rbase_dataset_contents"),
  "cran-coverage.db"             = c("coverage_summary", "coverage_file", "coverage_function"),
  # vcs_ai_models is one row per repo per tool per model; vcs_ai_rule_inventory
  # states each tier's breadth so a page reads the denominator instead of
  # asserting it; vcs_ai_silent_channels says which channels found nothing
  # anywhere and whether anyone has explained it, so a quiet channel can render
  # as "not measured" rather than as a confident zero.
  # repo_package_links is the only way to reach a package's repository once the
  # package has left CRAN or Bioconductor. vcs_signals_summary is rebuilt from
  # today's listings, so a delisted package loses its row the same day while its
  # AI and dev-tooling rows stay behind, keyed only by repo_id. The link table
  # is append-only (last_seen stops moving instead of the row going) and keys on
  # (repo_id, package, origin). repo_packages stays out: it is today's mapping
  # only, which vcs_signals_summary already carries.
  "vcs-signals-summary.db"       = c("vcs_signals_summary", "vcs_ai_signals", "vcs_dev_tooling",
                                     "vcs_ai_models", "vcs_ai_rule_inventory",
                                     "vcs_ai_silent_channels", "repo_package_links",
                                     # The rule and ruleset behind each dev-tooling column.
                                     "vcs_dev_tooling_rules",
                                     # Read by the AI pages; the producer's read state and search log stay out.
                                     "vcs_ai_search_coverage", "vcs_ai_review_signals",
                                     "vcs_ai_outside_prs", "vcs_ai_ruleset_history",
                                     # The only merged table that carries node ids and current owners,
                                     # so a moved or renamed repository is counted once.
                                     "vcs_repo_owner",
                                     # Pull requests per repository and quarter, the span each
                                     # repository's counts cover, and dated renames and transfers.
                                     # The walk cursor in vcs_ai_repo_reads stays out.
                                     "vcs_pr_quarterly", "vcs_pr_coverage", "vcs_repo_name_history"),
  # Security advisories from OSV, with the versions each affects and its change history.
  "osv-advisories.db"            = c("advisories", "advisory_ranges", "advisory_affected_versions",
                                     "advisory_upstream", "advisory_history", "advisory_meta"),
  # Subjects found among CRAN packages and the community collections, with their members.
  # The pipeline's own state (pipeline_runs, weekly_clusters, seen_packages, subject_name_basis) stays out.
  "cran-subjects.db"             = c("subjects", "subject_members", "subject_task_views",
                                     "collections", "collection_members", "collection_mentions"),
  "cran-task-views.db"           = c("cran_task_views", "cran_task_view_events", "cran_task_view_membership")
)

# Every source may describe its columns.
source_tables <- lapply(source_tables, function(tables) {
  if (is.null(tables)) NULL else c(tables, "data_dictionary")
})

#' Table names two sources may both bring, as table name -> the sources allowed
#' to share it. Only data_dictionary: every source may bring its own.
allowed_table_overlaps <- list(data_dictionary = source_dbs)

#' <table>__<index>, for an index whose own name is taken in the output. Cut to
#' 64 characters, the most MySQL allows, since the viewer mirrors index names.
qualified_index_name <- function(tbl, idx) {
  substr(paste0(tbl, "__", idx), 1L, 64L)
}

#' What holds a name in the output. Tables, indexes and views share one
#' namespace, matched without regard to case.
schema_holder <- function(con, name) {
  DBI::dbGetQuery(con,
    "SELECT type, tbl_name FROM main.sqlite_master WHERE lower(name) = lower(?)",
    params = list(name))
}

#' A source's CREATE INDEX under a new name, UNIQUE and everything from ON
#' onwards kept as written. NA when the statement cannot be read.
index_sql_as <- function(sql, new_name) {
  pat <- paste0("^\\s*CREATE\\s+(UNIQUE\\s+)?INDEX\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?",
                "(?:\"(?:[^\"]|\"\")+\"|\\[[^\\]]+\\]|`(?:[^`]|``)+`|[^\\s(]+)\\s*ON\\s")
  if (!grepl(pat, sql, perl = TRUE, ignore.case = TRUE)) return(NA_character_)
  quoted <- paste0('"', gsub('"', '""', new_name, fixed = TRUE), '"')
  sub(pat, paste0("CREATE \\1INDEX ", gsub("\\", "\\\\", quoted, fixed = TRUE), " ON "),
      sql, perl = TRUE, ignore.case = TRUE)
}

#' Create one source index in the output. IF NOT EXISTS quietly skipped a name
#' another table's index already had, which left the Bioconductor code-metrics
#' tables without theirs, so such a name now goes on as <table>__<index>.
#'
#' @return one-row data.frame: index, table, created_as, outcome ("created",
#'   "renamed", "present" or "failed") and note.
replay_index <- function(con, idx, tbl, sql) {
  row <- function(created_as, outcome, note = "") {
    data.frame(index = idx, table = tbl, created_as = created_as,
               outcome = outcome, note = note, stringsAsFactors = FALSE)
  }
  on_this_table <- function(holder) {
    nrow(holder) > 0 && holder$type[1] == "index" &&
      tolower(holder$tbl_name[1]) == tolower(tbl)
  }
  run <- function(stmt, created_as, outcome, note = "") {
    tryCatch({
      DBI::dbExecute(con, stmt)
      row(created_as, outcome, note)
    }, error = function(e) row(NA_character_, "failed", conditionMessage(e)))
  }

  holder <- schema_holder(con, idx)
  if (nrow(holder) == 0) return(run(sql, idx, "created"))
  if (on_this_table(holder)) {
    return(row(idx, "present", sprintf("%s already has an index by this name", tbl)))
  }

  held_by <- function(h) {
    switch(h$type[1],
           index = sprintf("an index on %s", h$tbl_name[1]),
           trigger = sprintf("a trigger on %s", h$tbl_name[1]),
           sprintf("%s %s", h$type[1], h$tbl_name[1]))
  }
  taken_by <- held_by(holder)
  new_name <- qualified_index_name(tbl, idx)
  again <- schema_holder(con, new_name)
  if (on_this_table(again)) {
    return(row(new_name, "present", sprintf("%s already has %s", tbl, new_name)))
  }
  if (nrow(again) > 0) {
    return(row(NA_character_, "failed", sprintf(
      "the name is taken by %s and %s by %s", taken_by, new_name, held_by(again))))
  }
  new_sql <- index_sql_as(sql, new_name)
  if (is.na(new_sql)) {
    return(row(NA_character_, "failed", sprintf(
      "the name is taken by %s and its CREATE INDEX could not be renamed", taken_by)))
  }
  run(new_sql, new_name, "renamed", sprintf("the name is taken by %s", taken_by))
}

#' Copy one source DB into the output connection: every allowlisted table the
#' source actually has, data_dictionary aside (see merge_dictionaries), created
#' from its own CREATE TABLE so keys and WITHOUT ROWID survive, then every index
#' the source declares on a table that copied.
#'
#' A listed table the source does not have is not an error. The allowlist
#' filters the source's own table list, so a table the producer has not
#' published yet simply copies nothing, and adding it here can land before the
#' producer does. An index on a table that did not copy is skipped with a note.
#'
#' Each table copies in its own transaction, so a table that fails is rolled
#' back, table and all, and named in `failed` without costing the others.
#'
#' When something outside a table's copy fails, whatever it has not committed is
#' rolled back and src is detached before the error propagates, so the next
#' source can still attach.
#'
#' @param con     output connection.
#' @param src_path path to the source SQLite file.
#' @param allow   NULL for every table, or the allowlisted table names.
#' @return list: tables (rows copied per table, in source order), failed (named
#'   character, table -> error) and indexes (one row per source index, see
#'   replay_index, with "skipped" for a table that did not copy).
merge_source_db <- function(con, src_path, allow) {
  DBI::dbExecute(con, "ATTACH DATABASE ? AS src", params = list(src_path))

  # SQLite refuses to detach a database while a transaction is open ("database
  # src is locked"), so a failed copy has to roll back before it detaches.
  # merge.R's error handler used to try them the other way round: the detach
  # failed, src stayed attached, and every later source then failed to attach
  # with "database src is already in use". One bad source cost every source
  # after it, cran-task-views always among them since it is last, and merge.R
  # refuses the release when the task-view tables are missing. ATTACH cannot
  # run inside a transaction, so any transaction open here is this copy's own.
  done <- FALSE
  on.exit(if (!done) {
    tryCatch(DBI::dbExecute(con, "ROLLBACK"), error = function(e) NULL)
    tryCatch(DBI::dbExecute(con, "DETACH DATABASE src"), error = function(e) NULL)
  }, add = TRUE)

  tables <- DBI::dbGetQuery(con,
    "SELECT name, sql FROM src.sqlite_master
     WHERE type = 'table' AND name NOT LIKE 'sqlite_%'"
  )

  if (!is.null(allow)) {
    tables <- tables[tables$name %in% allow, , drop = FALSE]
    cat("  Allowlist: copying only [", paste(allow, collapse = ", "), "]\n")
  }
  # One source's descriptions must not be poured over another's, and a
  # dictionary of the wrong shape must not fail its source.
  tables <- tables[tolower(tables$name) != "data_dictionary", , drop = FALSE]

  table_stats <- list()
  failed <- character()

  for (i in seq_len(nrow(tables))) {
    tbl_name <- tables$name[i]
    tbl_sql  <- tables$sql[i]

    cat("  Table:", tbl_name)

    # Create table if not exists, from the source's own CREATE TABLE
    create_sql <- sub(
      "^CREATE TABLE ",
      "CREATE TABLE IF NOT EXISTS ",
      tbl_sql,
      ignore.case = TRUE
    )

    copied <- tryCatch({
      DBI::dbExecute(con, "BEGIN TRANSACTION")
      DBI::dbExecute(con, create_sql)

      # Get column list from source table for INSERT
      col_info <- DBI::dbGetQuery(con, sprintf('PRAGMA src.table_info("%s")', tbl_name))
      cols_str <- paste(sprintf('"%s"', col_info$name), collapse = ", ")

      n_rows <- DBI::dbExecute(con, sprintf(
        'INSERT OR REPLACE INTO "%s" (%s) SELECT %s FROM src."%s"',
        tbl_name, cols_str, cols_str, tbl_name
      ))
      DBI::dbExecute(con, "COMMIT")
      n_rows
    }, error = function(e) {
      tryCatch(DBI::dbExecute(con, "ROLLBACK"), error = function(e2) NULL)
      structure(conditionMessage(e), class = "copy_failed")
    })

    if (inherits(copied, "copy_failed")) {
      failed[[tbl_name]] <- unclass(copied)
      cat(" -> FAILED, not copied:", unclass(copied), "\n")
    } else {
      table_stats[[tbl_name]] <- copied
      cat(" ->", copied, "rows\n")
    }
  }

  indexes <- DBI::dbGetQuery(con,
    "SELECT name, tbl_name, sql FROM src.sqlite_master
     WHERE type = 'index' AND sql IS NOT NULL"
  )
  indexes <- indexes[tolower(indexes$tbl_name) != "data_dictionary", , drop = FALSE]
  index_rows <- list(data.frame(index = character(), table = character(),
                                created_as = character(), outcome = character(),
                                note = character(), stringsAsFactors = FALSE))
  for (j in seq_len(nrow(indexes))) {
    idx <- indexes$name[j]
    tbl <- indexes$tbl_name[j]
    res <- if (tbl %in% names(table_stats)) {
      replay_index(con, idx, tbl, indexes$sql[j])
    } else {
      why <- if (tbl %in% names(failed)) "its table failed to copy" else "its table is not copied"
      data.frame(index = idx, table = tbl, created_as = NA_character_,
                 outcome = "skipped", note = why, stringsAsFactors = FALSE)
    }
    if (res$outcome == "renamed") {
      cat(sprintf("  Index %s: %s, so created on %s as %s\n", idx, res$note, tbl, res$created_as))
    } else if (res$outcome != "created") {
      cat(sprintf("  Index %s on %s %s: %s\n", idx, tbl, res$outcome, res$note))
    }
    index_rows[[length(index_rows) + 1L]] <- res
  }
  index_rows <- do.call(rbind, index_rows)
  if (nrow(index_rows) > 0) {
    counts <- table(factor(index_rows$outcome,
                           levels = c("created", "renamed", "present", "skipped", "failed")))
    counts <- counts[counts > 0]
    cat("  Indexes: ", paste(counts, names(counts), collapse = ", "), "\n", sep = "")
  }

  DBI::dbExecute(con, "DETACH DATABASE src")
  done <- TRUE

  list(tables = table_stats, failed = failed, indexes = index_rows)
}

#' What went wrong with one source's copy, as one line, or "" when nothing did.
source_failure_detail <- function(stats) {
  if (is.null(stats) || !identical(stats$status, "error")) return("")
  parts <- character()
  failed <- stats$failed_tables %||% character()
  if (length(failed)) {
    parts <- c(parts, sprintf("table %s: %s", names(failed), failed))
  }
  idx <- stats$indexes
  if (!is.null(idx) && nrow(idx)) {
    bad <- idx[idx$outcome == "failed", , drop = FALSE]
    if (nrow(bad)) parts <- c(parts, sprintf("index %s on %s: %s", bad$index, bad$table, bad$note))
  }
  if (!length(parts)) parts <- sprintf("nothing merged: %s", stats$reason %||% "unknown error")
  gsub("[\t\r\n]+", " ", paste(parts, collapse = "; "))
}

#' The tables a source DB would copy under its allowlist, read from its own
#' schema. NULL when the file cannot be read, which merge_source_db then reports.
source_table_names <- function(src_path, allow) {
  found <- tryCatch({
    src <- DBI::dbConnect(RSQLite::SQLite(), src_path)
    on.exit(DBI::dbDisconnect(src), add = TRUE)
    DBI::dbGetQuery(src, "SELECT name FROM sqlite_master
                          WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")$name
  }, error = function(e) NULL)
  if (is.null(found) || is.null(allow)) return(found)
  found[found %in% allow]
}

#' TRUE when `overlaps` lists every one of `srcs` for this table name.
overlap_allowed <- function(tbl, srcs, overlaps) {
  hit <- which(tolower(names(overlaps)) == tolower(tbl))
  length(hit) > 0 && all(srcs %in% overlaps[[hit[1]]])
}

#' Merge every source DB in order into the output connection. A source that is
#' missing is skipped and one that fails is reported, and either way the loop
#' goes on to the next source.
#'
#' No table name may come from two sources. SQLite matches table names without
#' regard to case, and CREATE TABLE IF NOT EXISTS plus INSERT OR REPLACE would
#' pour a second source's rows into the first one's table. The first source to
#' bring a name keeps it; a later one is refused that table and so does not
#' merge whole, unless `overlaps` lists both sources for the name.
#'
#' @param con         output connection.
#' @param sources_dir directory the source DBs were downloaded into.
#' @param dbs         source DB file names, in merge order.
#' @param tables      per-source allowlists, shaped like source_tables.
#' @param overlaps    table name -> sources allowed to share it, shaped like
#'   allowed_table_overlaps.
#' @return named list keyed by source file: status "merged", "skipped" or
#'   "error". A source that copied carries file_size, tables (rows per table),
#'   failed_tables and indexes, and is "error" when any table or index failed
#'   or a table was refused. One that failed outright carries only the reason.
merge_sources <- function(con, sources_dir, dbs = source_dbs, tables = source_tables,
                          overlaps = allowed_table_overlaps) {
  merge_stats <- list()
  # Lower-cased table name -> the source that brought it and its spelling there.
  taken <- list()

  for (db_file in dbs) {
    src_path <- file.path(sources_dir, db_file)
    cat("--- Processing:", db_file, "---\n")

    if (!file.exists(src_path)) {
      warning("Source DB not found, skipping: ", src_path, call. = FALSE)
      merge_stats[[db_file]] <- list(
        status = "skipped",
        reason = "file not found"
      )
      next
    }

    file_size <- file.info(src_path)$size
    cat("  File size:", format(file_size, big.mark = ","), "bytes\n")

    allow <- tables_to_merge_from(db_file, tables)
    brings <- source_table_names(src_path, allow)
    refused <- character()
    for (tbl in brings) {
      owner <- taken[[tolower(tbl)]]
      if (is.null(owner)) {
        taken[[tolower(tbl)]] <- list(source = db_file, name = tbl)
      } else if (!overlap_allowed(tbl, c(owner$source, db_file), overlaps)) {
        refused[[tbl]] <- sprintf("not copied, %s already brought a table named %s",
                                  owner$source, owner$name)
        cat("  Table:", tbl, "->", refused[[tbl]], "\n")
      }
    }
    if (length(refused)) allow <- setdiff(brings, names(refused))

    merge_stats[[db_file]] <- tryCatch({
      res <- merge_source_db(con, src_path, allow)
      failed <- c(res$failed, refused)
      whole <- !length(failed) && !any(res$indexes$outcome == "failed")
      list(
        status = if (whole) "merged" else "error",
        file_size = file_size,
        tables = res$tables,
        failed_tables = failed,
        indexes = res$indexes
      )
    }, error = function(e) {
      # merge_source_db has already rolled back and detached.
      list(
        status = "error",
        reason = conditionMessage(e)
      )
    })
    if (identical(merge_stats[[db_file]]$status, "error")) {
      warning("Error processing ", db_file, ": ",
              source_failure_detail(merge_stats[[db_file]]), call. = FALSE)
    }

    cat("\n")
  }

  merge_stats
}

#' Every source that did not merge whole, as source -> what failed. The gate
#' reads this, so a source that published without some of its tables fails the
#' run rather than passing as present.
merge_failures <- function(merge_stats) {
  out <- character()
  for (db_file in names(merge_stats)) {
    detail <- source_failure_detail(merge_stats[[db_file]])
    if (nzchar(detail)) out[[db_file]] <- detail
  }
  out
}

#' merge.R and check-freshness.R run as separate steps, so the failures travel
#' as a file beside .integrity-failed: one "source<TAB>detail" line each. No
#' failures means no file, and a stale one is removed.
write_merge_failures <- function(path, failures) {
  if (file.exists(path)) unlink(path)
  if (length(failures)) writeLines(paste(names(failures), failures, sep = "\t"), path)
  invisible(path)
}

read_merge_failures <- function(path) {
  if (!file.exists(path)) return(character())
  lines <- readLines(path, warn = FALSE)
  lines <- lines[nzchar(trimws(lines))]
  if (!length(lines)) return(character())
  src <- sub("\t.*$", "", lines)
  detail <- ifelse(grepl("\t", lines, fixed = TRUE), sub("^[^\t]*\t", "", lines), "")
  stats::setNames(detail, src)
}

#' One source's row in the release notes table.
source_note_row <- function(db_file, stats) {
  if (is.null(stats)) return(sprintf("| %s | unknown | - | - | - |", db_file))
  if (identical(stats$status, "skipped")) {
    return(sprintf("| %s | skipped (%s) | - | - | - |", db_file, stats$reason))
  }
  if (is.null(stats$tables)) return(sprintf("| %s | error | - | - | - |", db_file))
  status <- stats$status
  failed <- names(stats$failed_tables %||% character())
  if (length(failed)) status <- sprintf("%s, failed: %s", status, paste(failed, collapse = ", "))
  bad_idx <- if (!is.null(stats$indexes)) stats$indexes$index[stats$indexes$outcome == "failed"] else character()
  if (length(bad_idx)) {
    status <- sprintf("%s, index failed: %s", status, paste(bad_idx, collapse = ", "))
  }
  tbl_names <- names(stats$tables)
  sprintf("| %s | %s | %s | %s (%d) | %s |",
          db_file, status,
          format(stats$file_size, big.mark = ","),
          paste(tbl_names, collapse = ", "),
          length(tbl_names),
          format(sum(unlist(stats$tables)), big.mark = ","))
}

#' Post-merge safety check. When a source DB was present, verify its expected
#' tables landed in the output; returns the missing names (character(0) if none).
#' Guards against a partial edit silently dropping the task-view tables.
missing_expected_tables <- function(source_present, expected, present_tables) {
  if (!isTRUE(source_present)) return(character(0))
  setdiff(expected, present_tables)
}

#' TRUE when the output holds both tables the removal-reason step reads.
removal_reason_tables_present <- function(con) {
  has <- function(tbl) {
    nrow(DBI::dbGetQuery(con, "SELECT 1 FROM main.sqlite_master
                               WHERE type = 'table' AND name = ?", params = list(tbl))) > 0
  }
  has("package_versions") && has("cran_archive_history")
}

#' Give every removal event in package_versions CRAN's own reason: the one from
#' the cran_archive_history episode archived nearest the event, within
#' `window_days` days, whose reason is not blank. The feed can see a package
#' leave a few days before CRAN dates the archiving. An event with no such
#' episode keeps what cran-feed wrote, so no reason is ever replaced by NULL.
#'
#' @return the number of events updated; 0 when either table is absent.
enrich_removal_reasons <- function(con, window_days = 7L) {
  if (!removal_reason_tables_present(con)) return(0L)

  # Days apart, by date. julianday() of a date that does not parse is NULL, and
  # a NULL distance matches nothing. TRIM with an explicit set, because its
  # one-argument form strips spaces only.
  gap <- "ABS(julianday(substr(h.archived_on, 1, 10)) -
              julianday(substr(package_versions.detected_at, 1, 10)))"
  near <- sprintf("h.package = package_versions.package
    AND TRIM(COALESCE(h.removal_reason, ''), ' ' || char(9, 10, 11, 12, 13)) <> ''
    AND %s <= :window", gap)
  n <- DBI::dbExecute(con, sprintf(
    "UPDATE package_versions SET removal_reason = (
       SELECT h.removal_reason FROM cran_archive_history h
        WHERE %s
        ORDER BY %s, h.episode_seq DESC
        LIMIT 1)
      WHERE event_type = 'removed'
        AND EXISTS (SELECT 1 FROM cran_archive_history h WHERE %s)",
    near, gap, near), params = list(window = as.integer(window_days)))
  as.integer(n)
}

#' The merge log's line for the removal-reason step: that it was skipped when a
#' table is absent, else how many removal events took CRAN's reason and how many
#' keep what cran-feed wrote.
removal_reason_note <- function(con, n_updated) {
  if (!removal_reason_tables_present(con)) return("Skipped: required tables not found")
  n_removed <- DBI::dbGetQuery(con, "SELECT COUNT(*) AS n FROM package_versions
                                     WHERE event_type = 'removed'")$n
  sprintf("Gave %d removal events CRAN's archive reason; %d keep cran-feed's text",
          as.integer(n_updated), as.integer(n_removed - n_updated))
}

# ---------------------------------------------------------------------------
# data_dictionary: what each table and column means
# ---------------------------------------------------------------------------
dictionary_columns <- c("table_name", "column_name", "description", "unit",
                        "null_means", "source")

#' A message or name as one line of valid UTF-8, a bad byte written as <e9>.
one_line <- function(x) {
  gsub("[\t\r\n]+", " ", iconv(x, "UTF-8", "UTF-8", sub = "byte"))
}

#' The rows of a dictionary that say something. A row needs a table and a
#' description; column_name '' describes the table itself. An empty unit,
#' null_means or source is NULL. A row with a byte that is not UTF-8 in any
#' field is wrong text, so it is left out and the log names it and `file`.
clean_dictionary <- function(dict, file) {
  dict[] <- lapply(dict, as.character)
  valid <- vapply(dict[dictionary_columns], validUTF8, logical(nrow(dict)))
  dim(valid) <- c(nrow(dict), length(dictionary_columns))
  for (i in which(rowSums(!valid) > 0)) {
    column <- one_line(dict$column_name[i])
    name <- one_line(dict$table_name[i])
    name <- if (nzchar(column)) paste0(name, ".", column) else paste(name, "(the table)")
    cat(sprintf("  %s: row for %s left out, %s is not UTF-8\n", file, name,
                paste(dictionary_columns[!valid[i, ]], collapse = ", ")))
  }
  dict <- dict[rowSums(!valid) == 0, , drop = FALSE]
  says <- !is.na(dict$table_name) & nzchar(dict$table_name) & !is.na(dict$column_name) &
    !is.na(dict$description) & grepl("[^[:space:]]", dict$description)
  dict <- dict[says, dictionary_columns, drop = FALSE]
  for (field in c("unit", "null_means", "source")) {
    dict[[field]][!grepl("[^[:space:]]", dict[[field]])] <- NA_character_
  }
  dict
}

#' The data_dictionary of one source DB. NULL when it has none, and an error
#' when it is a view or lacks one of the six columns.
read_source_dictionary <- function(src_path) {
  src <- DBI::dbConnect(RSQLite::SQLite(), src_path)
  on.exit(DBI::dbDisconnect(src), add = TRUE)
  held <- DBI::dbGetQuery(src, "SELECT name, type FROM sqlite_master
    WHERE type IN ('table', 'view') AND lower(name) = 'data_dictionary'")
  if (!nrow(held)) return(NULL)
  if (held$type != "table") stop("data_dictionary is a ", held$type, ", not a table")
  found <- held$name
  have <- DBI::dbGetQuery(src, "SELECT name FROM pragma_table_info(?)",
                          params = list(found))$name
  lacking <- setdiff(dictionary_columns, tolower(have))
  if (length(lacking)) stop("no column ", paste(lacking, collapse = ", "))
  clean_dictionary(DBI::dbGetQuery(src, sprintf(
    'SELECT %s FROM "%s"',
    paste(sprintf("CAST(%s AS TEXT) AS %s", dictionary_columns, dictionary_columns),
          collapse = ", "),
    found)), basename(src_path))
}

#' The repository's own dictionary.csv, for the tables the merge makes itself.
read_dictionary_csv <- function(path) {
  dict <- utils::read.csv(path, colClasses = "character", na.strings = character(),
                          encoding = "UTF-8", check.names = FALSE)
  lacking <- setdiff(dictionary_columns, names(dict))
  if (length(lacking)) stop("no column ", paste(lacking, collapse = ", "))
  clean_dictionary(dict, basename(path))
}

#' The tables of the output, and the columns of one of them.
output_tables <- function(con) {
  DBI::dbGetQuery(con, "SELECT name FROM main.sqlite_master
    WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")$name
}
output_columns <- function(con, tbl) {
  DBI::dbGetQuery(con, "SELECT name FROM pragma_table_info(?)", params = list(tbl))$name
}

#' Rewrite a dictionary's table and column names in the output's own spelling,
#' since SQLite matches them without regard to case. A row whose table or column
#' is not in the output is dropped, unless its table is in `later`: one that a
#' later step of the workflow writes.
match_dictionary <- function(con, dict, later = character()) {
  tables <- output_tables(con)
  at <- match(tolower(dict$table_name), tolower(tables))
  keep <- !is.na(at) | dict$table_name %in% later
  for (tbl in unique(tables[at[!is.na(at)]])) {
    rows <- which(!is.na(at) & tables[at] == tbl)
    dict$table_name[rows] <- tbl
    columns <- output_columns(con, tbl)
    col_at <- match(tolower(dict$column_name[rows]), tolower(columns))
    for_table <- !nzchar(dict$column_name[rows])
    dict$column_name[rows] <- ifelse(for_table, "", columns[col_at])
    keep[rows] <- for_table | !is.na(col_at)
  }
  dict <- dict[keep, , drop = FALSE]
  dict[!duplicated(paste(tolower(dict$table_name), tolower(dict$column_name), sep = "\r")), ,
       drop = FALSE]
}

#' Build data_dictionary in the output from the dictionary of each source that
#' copied, and add the merge's own from `own`.
#'
#' A source describes only the tables it brought. A row about another table in
#' the output is left out and counted as foreign; a row about a table or column
#' that is not in the output, such as a source's state tables, is just left out.
#'
#' Nothing is written when no source has a row to give, so a release without any
#' dictionary is what it was. A dictionary that cannot be read is reported and
#' never fails its source.
#'
#' @return data.frame source, rows, foreign, one line per dictionary read, with
#'   attribute "unreadable": named character, file -> why.
merge_dictionaries <- function(con, sources_dir, merge_stats, dbs = source_dbs, own = NULL) {
  stats <- data.frame(source = character(), rows = integer(), foreign = integer(),
                      stringsAsFactors = FALSE)
  unreadable <- character()
  cannot_read <- function(file) {
    function(e) {
      why <- one_line(conditionMessage(e))
      cat(sprintf("  %s: its dictionary could not be read (%s)\n", file, why))
      unreadable[[file]] <<- why
      NULL
    }
  }
  present <- tolower(output_tables(con))

  taken <- list()
  for (db_file in dbs) {
    brought <- names(merge_stats[[db_file]]$tables)
    # A source that copied nothing has no table to describe.
    if (is.null(merge_stats[[db_file]]$tables)) next
    rows <- tryCatch({
      dict <- read_source_dictionary(file.path(sources_dir, db_file))
      if (!is.null(dict)) {
        mine <- tolower(dict$table_name) %in% tolower(brought)
        foreign <- sum(!mine & tolower(dict$table_name) %in% present)
        dict <- match_dictionary(con, dict[mine, , drop = FALSE])
        cat(sprintf("  %s: %d descriptions, %d about another source's table left out\n",
                    db_file, nrow(dict), foreign))
        stats[nrow(stats) + 1L, ] <- list(db_file, nrow(dict), foreign)
      }
      dict
    }, error = cannot_read(db_file))
    if (!is.null(rows)) taken[[db_file]] <- rows
  }

  taken <- do.call(rbind, unname(taken))
  if (!is.null(taken) && nrow(taken)) {
    DBI::dbWithTransaction(con, {
      DBI::dbExecute(con, "CREATE TABLE data_dictionary (
        table_name  TEXT NOT NULL,
        column_name TEXT NOT NULL,
        description TEXT NOT NULL,
        unit        TEXT,
        null_means  TEXT,
        source      TEXT,
        PRIMARY KEY (table_name, column_name))")
      DBI::dbAppendTable(con, "data_dictionary", taken)
      if (!is.null(own)) {
        # pipeline_metadata is written by collect-metadata.R, after the merge.
        mine <- tryCatch(
          match_dictionary(con, read_dictionary_csv(own), later = "pipeline_metadata"),
          error = cannot_read(basename(own)))
        if (!is.null(mine)) {
          # A source's row for the same name stands: the key takes one.
          key <- function(d) paste(tolower(d$table_name), tolower(d$column_name), sep = "\r")
          DBI::dbAppendTable(con, "data_dictionary", mine[!key(mine) %in% key(taken), ])
        }
      }
    })
  }

  attr(stats, "unreadable") <- unreadable
  stats
}

#' Columns in the output that no row of data_dictionary describes, as
#' data.frame table_name, column_name. data_dictionary itself and the tables an
#' FTS5 index keeps for itself are not counted.
dictionary_gaps <- function(con) {
  tables <- DBI::dbGetQuery(con, "SELECT name, sql FROM main.sqlite_master
    WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name")
  virtual <- tables$name[grepl("^CREATE VIRTUAL TABLE", tables$sql, ignore.case = TRUE)]
  internal <- outer(virtual, c("_data", "_idx", "_content", "_docsize", "_config"), paste0)
  names_in <- setdiff(tables$name, c("data_dictionary", internal))
  columns <- lapply(names_in, function(tbl) output_columns(con, tbl))
  all <- data.frame(table_name = rep(names_in, lengths(columns)),
                    column_name = as.character(unlist(columns)), stringsAsFactors = FALSE)
  if (!DBI::dbExistsTable(con, "data_dictionary")) return(all)
  described <- DBI::dbGetQuery(con, "SELECT table_name, column_name FROM data_dictionary")
  key <- function(d) paste(tolower(d$table_name), tolower(d$column_name), sep = "\r")
  gaps <- all[!key(all) %in% key(described), , drop = FALSE]
  rownames(gaps) <- NULL
  gaps
}

#' The release notes' section on descriptions: how many columns of each source
#' have none, and any dictionary that could not be read. Empty when there is
#' neither a dictionary nor a failure to report.
dictionary_note <- function(con, merge_stats, dict_stats, dbs = source_dbs) {
  lines <- character()
  if (DBI::dbExistsTable(con, "data_dictionary")) {
    gaps <- dictionary_gaps(con)
    owner <- rep("made by the merge", nrow(gaps))
    for (db_file in dbs) {
      owner[tolower(gaps$table_name) %in% tolower(names(merge_stats[[db_file]]$tables))] <- db_file
    }
    counts <- table(factor(owner, levels = c(dbs, "made by the merge")))
    counts <- counts[counts > 0]
    lines <- if (length(counts)) sprintf("- **%s**: %d", names(counts), as.integer(counts)) else "- none"
  }
  unreadable <- attr(dict_stats, "unreadable")
  if (length(unreadable)) {
    lines <- c(lines, sprintf("- %s: its dictionary could not be read (%s)",
                              names(unreadable), unreadable))
  }
  if (!length(lines)) return(character())
  c("", "## Columns without a description\n", lines)
}

#' data_dictionary as a CSV: by table, then each column's place in its table,
#' the table's own row first. Every value is quoted and NULL is empty, written
#' as UTF-8 whatever the locale.
write_dictionary_csv <- function(con, path) {
  dict <- DBI::dbGetQuery(con, sprintf("SELECT %s FROM data_dictionary ORDER BY rowid",
                                       paste(dictionary_columns, collapse = ", ")))
  place <- rep(NA_integer_, nrow(dict))
  for (tbl in unique(dict$table_name)) {
    rows <- dict$table_name == tbl
    place[rows] <- match(dict$column_name[rows], output_columns(con, tbl))
  }
  place[!nzchar(dict$column_name)] <- 0L
  # A table a later step writes has no places yet: its rows keep their order.
  dict <- dict[order(tolower(dict$table_name), place, method = "radix"), , drop = FALSE]
  quoted <- lapply(dict, function(v) {
    ifelse(is.na(v), "", paste0('"', gsub('"', '""', enc2utf8(v), fixed = TRUE), '"'))
  })
  lines <- c(paste(dictionary_columns, collapse = ","),
             do.call(paste, c(unname(quoted), sep = ",")))
  writeLines(lines, path, useBytes = TRUE)
  invisible(path)
}
