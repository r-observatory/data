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

test_that("gaps lists the columns without a description, and never fails the run", {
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

test_that("merge.R builds the dictionary after the merge and the release carries the csv", {
  merge <- readLines(file.path(getwd(), "..", "..", "merge.R"))
  expect_gt(grep("merge_dictionaries(", merge, fixed = TRUE)[1],
            grep("merge_sources(", merge, fixed = TRUE)[1])
  # After the tables the merge makes, so its own descriptions find them.
  expect_gt(grep("merge_dictionaries(", merge, fixed = TRUE)[1],
            grep("CREATE TABLE r_versions", merge, fixed = TRUE)[1])
  yml <- readLines(repo_file(".github", "workflows", "merge.yml"))
  expect_true(any(grepl("data-dictionary.csv", yml, fixed = TRUE)))
})
