# data_dictionary: every source may bring its column descriptions, and the merge
# joins them into one table. Sources here are real SQLite files.
testthat::local_edition(3)
source(file.path(getwd(), "..", "..", "merge_helpers.R"))

repo_file <- function(...) file.path(getwd(), "..", "..", "..", ...)

# One row of a dictionary. unit, null_means and source default to empty.
entry <- function(table_name, column_name, description, unit = NA_character_,
                  null_means = NA_character_, source = NA_character_) {
  data.frame(table_name = table_name, column_name = column_name,
             description = description, unit = unit, null_means = null_means,
             source = source, stringsAsFactors = FALSE)
}

# A source DB in `dir`: `sql` run in order, then `dict` as its data_dictionary.
make_source <- function(dir, file, sql = character(), dict = NULL) {
  db <- DBI::dbConnect(RSQLite::SQLite(), file.path(dir, file))
  on.exit(DBI::dbDisconnect(db), add = TRUE)
  for (s in sql) DBI::dbExecute(db, s)
  if (!is.null(dict)) {
    DBI::dbExecute(db, "CREATE TABLE data_dictionary (table_name TEXT NOT NULL,
      column_name TEXT NOT NULL, description TEXT, unit TEXT, null_means TEXT,
      source TEXT, PRIMARY KEY (table_name, column_name))")
    DBI::dbWriteTable(db, "data_dictionary", dict, append = TRUE)
  }
}

# Merge the sources in `dir` and their dictionaries, as merge.R does.
run_merge <- function(dir, dbs, own = NULL, env = parent.frame()) {
  con <- DBI::dbConnect(RSQLite::SQLite(), file.path(dir, "out.db"))
  withr::defer(DBI::dbDisconnect(con), envir = env)
  tables <- stats::setNames(vector("list", length(dbs)), dbs)
  capture.output({
    stats <- merge_sources(con, dir, dbs = dbs, tables = tables,
                           overlaps = list(data_dictionary = dbs))
    dict <- merge_dictionaries(con, dir, stats, dbs = dbs, own = own)
  })
  list(con = con, stats = stats, dict = dict)
}

published <- function(con) {
  DBI::dbGetQuery(con, "SELECT * FROM data_dictionary ORDER BY table_name, column_name")
}
has_dictionary <- function(con) DBI::dbExistsTable(con, "data_dictionary")

feed_sql <- "CREATE TABLE packages (name TEXT PRIMARY KEY, title TEXT)"
meta_sql <- "CREATE TABLE authors (id INTEGER PRIMARY KEY, given TEXT)"

test_that("two sources may both bring a dictionary", {
  dir <- withr::local_tempdir()
  make_source(dir, "a.db", c(feed_sql, "INSERT INTO packages VALUES ('cli', 'T')"),
              rbind(entry("packages", "", "One row per package."),
                    entry("packages", "name", "Package name.", source = "CRAN")))
  make_source(dir, "b.db", meta_sql, entry("authors", "given", "Given name.", unit = "",
                                           null_means = "not known"))
  m <- run_merge(dir, c("a.db", "b.db"))

  expect_equal(unname(vapply(m$stats, function(s) s$status, "")), c("merged", "merged"))
  expect_length(merge_failures(m$stats), 0L)
  got <- published(m$con)
  expect_equal(got$table_name, c("authors", "packages", "packages"))
  expect_equal(got$column_name, c("given", "", "name"))
  # An empty unit is NULL, not ''.
  expect_true(is.na(got$unit[1]))
  expect_equal(got$null_means, c("not known", NA, NA))
  expect_equal(m$dict, data.frame(source = c("a.db", "b.db"), rows = c(2L, 1L),
                                  foreign = c(0L, 0L)), ignore_attr = TRUE)
  info <- DBI::dbGetQuery(m$con, "PRAGMA table_info(data_dictionary)")
  expect_equal(info$name, c("table_name", "column_name", "description", "unit",
                            "null_means", "source"))
  expect_true(all(info$type == "TEXT"))
  expect_equal(info$pk[1:2], c(1L, 2L))
})

test_that("a source cannot describe a table another source brought", {
  dir <- withr::local_tempdir()
  make_source(dir, "a.db", feed_sql, entry("packages", "name", "The owner's text."))
  make_source(dir, "b.db", meta_sql, rbind(entry("Packages", "name", "Someone else's text."),
                                           entry("authors", "id", "Row number.")))
  m <- run_merge(dir, c("a.db", "b.db"))

  got <- published(m$con)
  expect_equal(got$description[got$table_name == "packages"], "The owner's text.")
  expect_equal(m$dict$foreign, c(0L, 1L))
  expect_equal(m$dict$rows, c(1L, 1L))

  # The same when the owner has no dictionary: the other's text does not stand in.
  dir <- withr::local_tempdir()
  make_source(dir, "a.db", feed_sql)
  make_source(dir, "b.db", meta_sql, rbind(entry("packages", "name", "Someone else's text."),
                                           entry("authors", "id", "Row number.")))
  m <- run_merge(dir, c("a.db", "b.db"))
  expect_equal(published(m$con)$table_name, "authors")
  expect_equal(m$dict$foreign, 1L)
})

test_that("a source without a dictionary merges as before", {
  dir <- withr::local_tempdir()
  make_source(dir, "a.db", c(feed_sql, "INSERT INTO packages VALUES ('cli', 'T')"))
  make_source(dir, "b.db", meta_sql)
  m <- run_merge(dir, c("a.db", "b.db"), own = repo_file("dictionary.csv"))

  expect_equal(unname(vapply(m$stats, function(s) s$status, "")), c("merged", "merged"))
  # Not even the merge's own descriptions: the release is what it was.
  expect_false(has_dictionary(m$con))
  expect_equal(nrow(m$dict), 0L)
  expect_length(dictionary_note(m$con, m$stats, m$dict, dbs = c("a.db", "b.db")), 0L)
})

test_that("an empty or wrongly shaped dictionary leaves its source merged", {
  dir <- withr::local_tempdir()
  make_source(dir, "a.db", feed_sql, entry("packages", "name", "x")[0, ])
  make_source(dir, "b.db", c(meta_sql, "CREATE TABLE data_dictionary (col TEXT, text TEXT)",
                             "INSERT INTO data_dictionary VALUES ('id', 'Row number.')",
                             "CREATE INDEX idx_dd ON data_dictionary(col)"))
  m <- run_merge(dir, c("a.db", "b.db"))

  expect_equal(unname(vapply(m$stats, function(s) s$status, "")), c("merged", "merged"))
  expect_length(merge_failures(m$stats), 0L)
  expect_false(has_dictionary(m$con))
  note <- dictionary_note(m$con, m$stats, m$dict, dbs = c("a.db", "b.db"))
  expect_equal(sum(grepl("b.db", note, fixed = TRUE)), 1L)
  expect_false(any(grepl("a.db", note, fixed = TRUE)))
})

test_that("a row without a description is not published", {
  dir <- withr::local_tempdir()
  make_source(dir, "a.db", feed_sql, rbind(entry("packages", "name", ""),
                                           entry("packages", "title", NA),
                                           entry("packages", "", "One row per package.")))
  m <- run_merge(dir, "a.db")
  expect_equal(published(m$con)$column_name, "")
})

test_that("a description of a table that is not merged is left out", {
  dir <- withr::local_tempdir()
  make_source(dir, "a.db", c(feed_sql, "CREATE TABLE read_state (k TEXT)"),
              rbind(entry("packages", "name", "Package name."),
                    entry("read_state", "k", "State."),
                    entry("packages", "gone", "A column that is not there.")))
  con <- DBI::dbConnect(RSQLite::SQLite(), file.path(dir, "out.db"))
  on.exit(DBI::dbDisconnect(con), add = TRUE)
  capture.output({
    stats <- merge_sources(con, dir, dbs = "a.db",
                           tables = list("a.db" = c("packages", "data_dictionary")),
                           overlaps = list(data_dictionary = "a.db"))
    dict <- merge_dictionaries(con, dir, stats, dbs = "a.db")
  })
  expect_equal(published(con)$column_name, "name")
  # Not an error, and not another source's table.
  expect_equal(dict$foreign, 0L)
  expect_length(attr(dict, "unreadable"), 0L)
  expect_equal(stats[["a.db"]]$status, "merged")
})

test_that("names match without regard to case", {
  dir <- withr::local_tempdir()
  make_source(dir, "a.db", feed_sql, rbind(entry("Packages", "", "One row per package."),
                                           entry("PACKAGES", "Name", "Package name.")))
  m <- run_merge(dir, "a.db")
  # Written with the database's own spelling.
  expect_equal(published(m$con)$table_name, c("packages", "packages"))
  expect_equal(published(m$con)$column_name, c("", "name"))
  gaps <- dictionary_gaps(m$con)
  expect_equal(gaps, data.frame(table_name = "packages", column_name = "title"))
})

test_that("gaps lists the columns without a description", {
  dir <- withr::local_tempdir()
  make_source(dir, "a.db", feed_sql, entry("packages", "name", "Package name."))
  make_source(dir, "b.db", meta_sql)
  m <- run_merge(dir, c("a.db", "b.db"))
  DBI::dbExecute(m$con, "CREATE TABLE r_versions (version TEXT)")
  DBI::dbExecute(m$con, "CREATE VIRTUAL TABLE packages_fts USING fts5(name)")

  gaps <- dictionary_gaps(m$con)
  # The dictionary and the search index's own tables are not counted.
  expect_equal(paste(gaps$table_name, gaps$column_name),
               c("authors id", "authors given", "packages title",
                 "packages_fts name", "r_versions version"))

  note <- dictionary_note(m$con, m$stats, m$dict, dbs = c("a.db", "b.db"))
  expect_true("## Columns without a description\n" %in% note)
  expect_true("- **a.db**: 1" %in% note)
  expect_true("- **b.db**: 2" %in% note)
  expect_true("- **made by the merge**: 2" %in% note)
  # Numbers only, never the list.
  expect_false(any(grepl("given|title", note)))
})

test_that("the csv keeps commas, quotes and line breaks", {
  dir <- withr::local_tempdir()
  awkward <- "Size, in \"lines\"\nof code \u00e9"
  make_source(dir, "a.db", c("CREATE TABLE zeta (b TEXT, a TEXT)", feed_sql),
              rbind(entry("zeta", "a", "Second column."), entry("zeta", "b", awkward, unit = "lines"),
                    entry("packages", "name", "Package name."), entry("zeta", "", "Zeta.")))
  m <- run_merge(dir, "a.db")
  path <- file.path(dir, "data-dictionary.csv")
  write_dictionary_csv(m$con, path)

  back <- utils::read.csv(path, colClasses = "character", na.strings = character(),
                          encoding = "UTF-8")
  expect_equal(names(back), c("table_name", "column_name", "description", "unit",
                              "null_means", "source"))
  # By table, then the column's place in it, the table's own row first.
  expect_equal(paste(back$table_name, back$column_name),
               c("packages name", "zeta ", "zeta b", "zeta a"))
  expect_equal(back$description[3], awkward)
  expect_equal(back$unit, c("", "", "lines", ""))
})

test_that("dictionary.csv describes every column of the tables the merge makes", {
  source(file.path(getwd(), "..", "..", "pipeline_metadata.R"))
  dir <- withr::local_tempdir()
  make_source(dir, "a.db", feed_sql, entry("packages", "name", "Package name."))
  con <- DBI::dbConnect(RSQLite::SQLite(), file.path(dir, "out.db"))
  on.exit(DBI::dbDisconnect(con), add = TRUE)
  # As merge.R declares them.
  merge <- paste(readLines(file.path(getwd(), "..", "..", "merge.R")), collapse = "\n")
  made <- c(
    "CREATE TABLE copr_packages (name TEXT PRIMARY KEY, name_lower TEXT NOT NULL)",
    "CREATE TABLE r_versions (version TEXT PRIMARY KEY, released DATE NOT NULL)")
  for (s in made) {
    expect_true(grepl(s, merge, fixed = TRUE), info = s)
    DBI::dbExecute(con, s)
  }
  DBI::dbExecute(con, "CREATE VIRTUAL TABLE packages_fts USING fts5(name, title, description, maintainer)")
  capture.output({
    stats <- merge_sources(con, dir, dbs = "a.db", tables = list("a.db" = NULL))
    dict <- merge_dictionaries(con, dir, stats, dbs = "a.db", own = repo_file("dictionary.csv"))
  })
  expect_length(attr(dict, "unreadable"), 0L)
  # pipeline_metadata is written by a later step, and is described already.
  write_pipeline_metadata(con, data.frame())

  gaps <- dictionary_gaps(con)
  expect_equal(gaps$table_name, "packages")

  own <- utils::read.csv(repo_file("dictionary.csv"), colClasses = "character",
                         na.strings = character(), encoding = "UTF-8")
  got <- published(con)
  # No row of the file is left over, and every table has a line of its own.
  expect_equal(nrow(got), nrow(own) + 1L)
  made_tables <- c("copr_packages", "data_dictionary", "packages_fts",
                   "pipeline_metadata", "r_versions")
  expect_setequal(own$table_name, made_tables)
  expect_setequal(own$table_name[own$column_name == ""], made_tables)
  expect_true(all(nzchar(own$description)))
  columns <- DBI::dbGetQuery(con, "SELECT name FROM pragma_table_info('data_dictionary')")$name
  expect_setequal(own$column_name[own$table_name == "data_dictionary"], c("", columns))
  expect_false(any(grepl("@", unlist(own), fixed = TRUE)))
})

test_that("merge.R builds the dictionary after the merge and its own tables", {
  merge <- readLines(file.path(getwd(), "..", "..", "merge.R"))
  expect_gt(grep("merge_dictionaries(", merge, fixed = TRUE)[1],
            grep("merge_sources(", merge, fixed = TRUE)[1])
  # After the tables the merge makes, so its own descriptions find them.
  expect_gt(grep("merge_dictionaries(", merge, fixed = TRUE)[1],
            grep("CREATE TABLE r_versions", merge, fixed = TRUE)[1])
  expect_true("data-dictionary.csv" %in% readLines(repo_file(".gitignore")))
})

# ---------------------------------------------------------------------------
# merge.R as the workflow runs it
# ---------------------------------------------------------------------------

# Runs a copy of merge.R on the sources in `dir`/sources, with `override`
# appended to its helpers. The network is pointed at a closed port, so the COPR
# and R version tables are not built.
run_merge_script <- function(dir, override = character()) {
  scripts <- file.path(dir, "scripts")
  dir.create(scripts)
  file.copy(file.path(getwd(), "..", "..", c("merge.R", "merge_helpers.R")), scripts)
  file.copy(repo_file("dictionary.csv"), dir)
  cat(override, file = file.path(scripts, "merge_helpers.R"), sep = "\n", append = TRUE)
  withr::local_dir(dir)
  withr::local_envvar(https_proxy = "http://127.0.0.1:9", HTTPS_PROXY = "http://127.0.0.1:9",
                      no_proxy = "", NO_PROXY = "")
  out <- suppressWarnings(system2(file.path(R.home("bin"), "Rscript"),
    c("scripts/merge.R", "sources", "observatory.db"), stdout = TRUE, stderr = TRUE))
  list(status = attr(out, "status") %||% 0L, out = paste(out, collapse = "\n"),
       notes = if (file.exists("release_notes.md")) readLines("release_notes.md"),
       csv = file.exists("data-dictionary.csv"))
}

stage_sources <- function(env = parent.frame()) {
  dir <- withr::local_tempdir(.local_envir = env)
  dir.create(file.path(dir, "sources"))
  # The columns merge.R's search index reads.
  make_source(file.path(dir, "sources"), "feed.db",
              "CREATE TABLE packages (name TEXT PRIMARY KEY, title TEXT, description TEXT,
                 maintainer TEXT)",
              entry("packages", "name", "Package name."))
  # Left by an earlier run.
  writeLines("stale", file.path(dir, "data-dictionary.csv"))
  dir
}

test_that("merge.R writes the csv and counts the gaps in the notes", {
  r <- run_merge_script(stage_sources())
  expect_equal(r$status, 0L, info = r$out)
  expect_true("## Columns without a description" %in% r$notes, info = r$out)
  expect_true("- **feed.db**: 3" %in% r$notes)
  expect_true(r$csv)
})

test_that("merge.R finishes when the dictionary step fails, and says so in the notes", {
  r <- run_merge_script(stage_sources(), override =
    'merge_dictionaries <- function(...) stop("boom \\xe9\\nsecond line")')
  expect_equal(r$status, 0L, info = r$out)
  expect_true("- The data dictionary failed: boom <e9> second line" %in% r$notes,
              info = r$out)
  expect_true("## Combined Tables" %in% r$notes)
  expect_false(r$csv)
})

test_that("merge.R leaves no half-written csv behind", {
  r <- run_merge_script(stage_sources(), override =
    'write_dictionary_csv <- function(con, path) { writeLines("half", path); stop("disk full") }')
  expect_equal(r$status, 0L, info = r$out)
  expect_true("- The data dictionary failed: disk full" %in% r$notes, info = r$out)
  expect_false(r$csv)
})

# ---------------------------------------------------------------------------
# The release step of merge.yml, against a stand-in gh
# ---------------------------------------------------------------------------

release_script <- function() {
  yml <- readLines(repo_file(".github", "workflows", "merge.yml"))
  at <- grep("- name: Create release", yml, fixed = TRUE)
  stopifnot(length(at) == 1L)
  run <- at + grep("^\\s*run: \\|", yml[-seq_len(at)])[1]
  nxt <- run + grep("^      - name:", yml[-seq_len(run)])[1]
  sub("^          ", "", yml[(run + 1L):(nxt - 1L)])
}

# `upload` is what the stand-in does with the CSV's upload: "ok", "fail", or
# "hang", where the stand-in timeout gives up as the real one would.
run_release <- function(csv, upload = "ok") {
  dir <- withr::local_tempdir()
  bin <- file.path(dir, "bin"); dir.create(bin)
  writeLines(c("#!/bin/sh", 'echo "$*" >> calls',
               if (upload == "fail") '[ "$2" = upload ] && { echo "HTTP 502" >&2; exit 1; }',
               "exit 0"), file.path(bin, "gh"))
  writeLines(c("#!/bin/sh", "exit 0"), file.path(bin, "git"))
  writeLines(c("#!/bin/sh",
               if (upload == "hang") "exit 124" else c("shift", 'exec "$@"')),
             file.path(bin, "timeout"))
  Sys.chmod(list.files(bin, full.names = TRUE), "755")
  file.create(file.path(dir, c("observatory.db.zst", "release_notes.md")))
  if (csv) file.create(file.path(dir, "data-dictionary.csv"))
  writeLines(release_script(), file.path(dir, "step.sh"))
  withr::local_dir(dir)
  withr::local_envvar(PATH = paste(bin, Sys.getenv("PATH"), sep = ":"))
  out <- suppressWarnings(system2("bash", c("-e", "step.sh"), stdout = TRUE, stderr = TRUE))
  calls <- readLines("calls")
  list(status = attr(out, "status") %||% 0L, out = out, calls = calls,
       create = grep("^release create ", calls, value = TRUE),
       upload = grep("^release upload ", calls, value = TRUE),
       warnings = grep("::warning::", out, fixed = TRUE, value = TRUE),
       published = file.exists("release-published"))
}

test_that("the release is created with the database alone, and the csv follows", {
  r <- run_release(csv = TRUE)
  expect_equal(r$status, 0L, info = paste(r$out, collapse = "\n"))
  expect_match(r$create, "^release create v[0-9-]+ observatory\\.db\\.zst --title ")
  expect_false(grepl("data-dictionary", r$create))
  expect_match(r$upload, "^release upload v[0-9-]+ data-dictionary\\.csv$")
  expect_length(r$warnings, 0L)
  expect_true(r$published)
})

test_that("a release without a dictionary uploads nothing more", {
  r <- run_release(csv = FALSE)
  expect_equal(r$status, 0L, info = paste(r$out, collapse = "\n"))
  expect_match(r$create, " observatory\\.db\\.zst --title ")
  expect_length(r$upload, 0L)
  expect_true(r$published)
})

test_that("a csv that does not upload is one warning and no more", {
  for (upload in c("fail", "hang")) {
    r <- run_release(csv = TRUE, upload = upload)
    expect_equal(r$status, 0L, info = upload)
    expect_length(r$warnings, 1L)
    expect_match(r$create, " observatory\\.db\\.zst --title ")
    expect_true(r$published, info = upload)
  }
})

# ---------------------------------------------------------------------------
# Dictionaries that are not as they should be
# ---------------------------------------------------------------------------

# A data_dictionary with no key and no column types, its rows as SQL values.
loose_dictionary <- function(...) {
  c("CREATE TABLE data_dictionary (table_name, column_name, description, unit,
       null_means, source)",
    paste("INSERT INTO data_dictionary VALUES", c(...)))
}

test_that("a row given twice is published once", {
  dir <- withr::local_tempdir()
  make_source(dir, "a.db", c(feed_sql, loose_dictionary(
    "('packages', 'name', 'Package name.', NULL, NULL, NULL)",
    "('packages', 'name', 'Package name.', NULL, NULL, NULL)",
    "('Packages', 'NAME', 'Said again.', NULL, NULL, NULL)")))
  m <- run_merge(dir, "a.db")
  expect_equal(published(m$con)$description, "Package name.")
  expect_length(attr(m$dict, "unreadable"), 0L)
})

test_that("values that are not text are published as SQLite writes them", {
  dir <- withr::local_tempdir()
  make_source(dir, "a.db", c(feed_sql, loose_dictionary(
    "('packages', 'name', 'Package name.', 100000, NULL, NULL)",
    "('packages', 'title', 'Title.', 'lines', NULL, x'4352414e')")))
  got <- published(run_merge(dir, "a.db")$con)
  expect_equal(got$unit, c("100000", "lines"))
  expect_equal(got$source, c(NA, "CRAN"))
})

test_that("a bad dictionary.csv costs the merge's rows, not the sources'", {
  dir <- withr::local_tempdir()
  make_source(dir, "a.db", feed_sql, entry("packages", "name", "Package name."))
  writeLines(c("col,text", "a,b"), file.path(dir, "bad.csv"))
  m <- run_merge(dir, "a.db", own = file.path(dir, "bad.csv"))
  expect_equal(published(m$con)$description, "Package name.")
  expect_equal(names(attr(m$dict, "unreadable")), "bad.csv")
})

test_that("a source describing a table the merge also describes loses nothing", {
  dir <- withr::local_tempdir()
  make_source(dir, "a.db", "CREATE TABLE r_versions (version TEXT, released DATE)",
              entry("R_versions", "Version", "The source's text."))
  m <- run_merge(dir, "a.db", own = repo_file("dictionary.csv"))
  got <- published(m$con)
  got <- got[got$table_name == "r_versions", ]
  expect_equal(got$column_name, c("", "released", "version"))
  expect_equal(got$description[3], "The source's text.")
  expect_length(attr(m$dict, "unreadable"), 0L)
})

test_that("an error carrying a bad byte costs that source alone", {
  dir <- withr::local_tempdir()
  make_source(dir, "a.db", feed_sql)
  make_source(dir, "b.db", meta_sql, entry("authors", "id", "Row number."))
  helpers <- environment(merge_dictionaries)
  read <- helpers$read_source_dictionary
  withr::defer(assign("read_source_dictionary", read, envir = helpers))
  assign("read_source_dictionary", envir = helpers, function(src_path) {
    if (basename(src_path) == "a.db") stop("invalid input 'caf\xe9'")
    read(src_path)
  })
  m <- run_merge(dir, c("a.db", "b.db"))
  expect_equal(published(m$con)$table_name, "authors")
  expect_match(attr(m$dict, "unreadable")[["a.db"]], "caf<e9>", fixed = TRUE)
})

test_that("a view named data_dictionary is reported, and its source merges", {
  dir <- withr::local_tempdir()
  make_source(dir, "a.db", c(feed_sql,
    "CREATE VIEW data_dictionary AS SELECT 'packages' AS table_name"))
  m <- run_merge(dir, "a.db")
  expect_equal(m$stats[["a.db"]]$status, "merged")
  expect_match(attr(m$dict, "unreadable")[["a.db"]], "view")
  expect_length(grep("a.db", dictionary_note(m$con, m$stats, m$dict, dbs = "a.db")), 1L)
})

test_that("a row that is not UTF-8 is left out, and the log says which", {
  dir <- withr::local_tempdir()
  # E9 alone, as Latin-1 writes it.
  bad <- "CAST(x'436166e9' AS TEXT)"
  make_source(dir, "a.db", c(feed_sql, loose_dictionary(
    sprintf("('packages', '', %s, NULL, NULL, NULL)", bad),
    sprintf("('packages', 'name', 'Package name.', %s, NULL, NULL)", bad),
    sprintf("(%s, 'name', 'Whose.', NULL, NULL, NULL)", bad),
    "('packages', 'title', 'Title.', NULL, NULL, NULL)")))
  con <- DBI::dbConnect(RSQLite::SQLite(), file.path(dir, "out.db"))
  on.exit(DBI::dbDisconnect(con), add = TRUE)
  log <- capture.output({
    stats <- merge_sources(con, dir, dbs = "a.db", tables = list("a.db" = NULL))
    expect_no_warning(dict <- merge_dictionaries(con, dir, stats, dbs = "a.db"))
  })
  expect_equal(published(con)$column_name, "title")
  expect_length(attr(dict, "unreadable"), 0L)
  expect_true("  a.db: row for packages (the table) left out, description is not UTF-8" %in% log)
  expect_true("  a.db: row for packages.name left out, unit is not UTF-8" %in% log)
  expect_true("  a.db: row for Caf<e9>.name left out, table_name is not UTF-8" %in% log)
})

test_that("the text of pipeline_metadata names each step of a fallback", {
  source(file.path(getwd(), "..", "..", "pipeline_metadata.R"))
  row <- function(man) {
    build_pipeline_metadata(list(list(
      cfg = list(name = "p", repo = "r/p", schedule = "daily", max_age_h = 1L),
      release = list(tag = "current", published_at = "2026-01-01T00:00:00Z"),
      manifest = man, repo_commit = "2026-01-02T00:00:00Z")), "2026-01-09T00:00:00Z")
  }
  got <- row(list(generated_at = "2026-01-03T00:00:00Z"))
  expect_equal(c(got$last_checked, got$last_changed), rep("2026-01-03T00:00:00Z", 2))
  got <- row(list())
  expect_equal(c(got$last_checked, got$last_changed), rep("2026-01-02T00:00:00Z", 2))

  own <- utils::read.csv(repo_file("dictionary.csv"), colClasses = "character")
  says <- function(column, ...) {
    text <- own$description[own$table_name == "pipeline_metadata" & own$column_name == column]
    at <- vapply(c(...), function(w) as.integer(regexpr(w, text, fixed = TRUE)), integer(1))
    expect_true(all(at > 0) && !is.unsorted(at), info = paste(column, text))
  }
  says("last_checked", "last_checked", "generated_at", "release", "commit")
  says("last_changed", "last_changed", "generated_at", "release", "commit")
  says("data_through", "data_through", "summary", "shard")
  says("complete", "its complete", "bootstrap.bootstrap_complete")
})
