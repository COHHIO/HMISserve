# Helpers for the output tests
#
# capture_uploads() stands in for HMISdata::upload_hmis_data() until #26
# separates compute from publish. expect_matches_contract() checks one
# published table against its entry in inst/contracts/outputs.yml.
#
# Convention the coverage guard (test-output-coverage.R) relies on: every
# published file gets one line of the form
#
#   expect_matches_contract(up[["file_name.parquet"]], "file_name")
#
# with the file name as a string literal, so it can be found by grep.

contract_file <- function() {
  installed <- system.file("contracts", "outputs.yml", package = "HMISserve")
  if (nzchar(installed)) return(installed)
  testthat::test_path("..", "..", "inst", "contracts", "outputs.yml")
}

load_output_contract <- function() {
  testthat::skip_if_not_installed("yaml")
  path <- contract_file()
  testthat::expect_true(file.exists(path), info = "outputs.yml is missing. Run dev/build_contract.R.")
  yaml::read_yaml(path)
}

contract_entry <- function(name, format = "parquet") {
  entries <- load_output_contract()$files
  hit <- Filter(function(e) identical(e$name, name) && identical(e$format, format), entries)
  testthat::expect_length(hit, 1)
  hit[[1]]
}

#' Run `code` with HMISdata::upload_hmis_data() replaced by a recorder.
#'
#' Returns a named list, one element per call and named by `file_name`. Each
#' element holds the uploaded `data` and the `bucket`, `folder` and `format`
#' it was sent with. A file uploaded twice is an error, since the second call
#' would silently overwrite the first.
#'
#' Also pins DATA_ENV and the run date (HMISSERVE_RUN_DATE, see run_date()),
#' so nothing depends on the developer's environment or on today's date.
capture_uploads <- function(code, as_of = fx_as_of) {
  uploads <- list()
  # The producers publish to Sys.getenv("DATA_ENV", "RME"); pin it so a
  # developer's own DATA_ENV doesn't change what the tests expect.
  withr::local_envvar(DATA_ENV = NA, HMISSERVE_RUN_DATE = as.character(as_of))
  testthat::local_mocked_bindings(
    upload_hmis_data = function(x, bucket = NULL, folder = NULL, file_name = NULL, format = NULL, ...) {
      if (!is.null(uploads[[file_name]])) {
        stop("upload_hmis_data() called twice for ", file_name, call. = FALSE)
      }
      uploads[[file_name]] <<- list(data = x, bucket = bucket, folder = folder, format = format)
      invisible(NULL)
    },
    .package = "HMISdata"
  )
  force(code)
  uploads
}

# Month columns (Oct2026, Sep2026, ...) are named for the run date, so the
# contract's names can't match a pinned test date. They are compared by
# position instead, and month_names_match() checks the names themselves.
month_pattern <- "^[A-Z][a-z]{2}[0-9]{4}$"

month_cols <- function(df) grep(month_pattern, names(df), value = TRUE)

mask_months <- function(types) {
  is_month <- grepl(month_pattern, names(types))
  names(types)[is_month] <- paste0("<month ", seq_len(sum(is_month)), ">")
  types
}

# The real Project and Enrollment tables carry ProjectType and AgeAtEntry as
# double (the contract says so for every output that has them); the fixtures
# use integer.
as_pipeline_types <- function(df) {
  dplyr::mutate(df, dplyr::across(dplyr::any_of(c("ProjectType", "AgeAtEntry")), as.double))
}

#' Pin lubridate::today() to the fixture date for the calling test.
#'
#' Some producers (vets, vet_active) measure 14- and 90-day windows from
#' today() instead of run_date(). Call this at the top of a runner function.
local_fixture_today <- function(as_of = fx_as_of, env = parent.frame()) {
  testthat::local_mocked_bindings(
    today = function(tzone = "") as.Date(as_of),
    .package = "lubridate",
    .env = env
  )
}

# Project as the pipeline hands it to a producer: double ProjectType, plus
# the ProgramCoC column the fixtures don't carry.
fx_pipeline_project <- function(...) {
  out <- as_pipeline_types(fx_project(...))
  if (!"ProgramCoC" %in% names(out)) out$ProgramCoC <- "OH-507"
  out
}

# Arrow type strings for a data frame, in column order. Uses the same type
# mapping arrow applies when the file is written.
arrow_types <- function(df) {
  schema <- arrow::arrow_table(df)$schema
  vapply(schema$fields, function(f) f$type$ToString(), character(1)) |>
    rlang::set_names(names(df))
}

#' Check one upload against its contract entry.
#'
#' `up` is an element of capture_uploads(): the data plus where it went.
#' Checks the destination, the column names and order, the arrow types, and
#' that the table is non-empty unless the contract allows it. Set
#' `ignore_order` only where the column order depends on the data (a
#' pivot_wider() whose new columns follow the order values first appear in).
expect_matches_contract <- function(up, name, format = "parquet", ignore_order = FALSE) {
  entry <- contract_entry(name, format)
  meta <- load_output_contract()$meta
  label <- paste0(name, ".", format)

  testthat::expect_false(is.null(up), label = paste(label, "was uploaded"))
  if (is.null(up)) return(invisible())

  testthat::expect_equal(up$bucket, meta$bucket, label = paste(label, "bucket"))
  testthat::expect_equal(up$folder, meta$folder, label = paste(label, "folder"))
  testthat::expect_equal(up$format, format, label = paste(label, "format"))

  if (!is.null(entry$schema)) {
    expected <- mask_months(unlist(entry$schema))
    actual <- mask_months(arrow_types(up$data))
    if (ignore_order) {
      expected <- expected[sort(names(expected))]
      actual <- actual[sort(names(actual))]
    }
    testthat::expect_equal(actual, expected, label = paste(label, "schema"))
  }
  if (!isTRUE(entry$may_be_empty)) {
    testthat::expect_gt(nrow(up$data), 0, label = paste(label, "rows"))
  }
  invisible(up$data)
}