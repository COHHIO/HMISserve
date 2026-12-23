# Every published file has an output test
#
# Static check: for each contract entry, some tests/testthat/test-output-*.R
# must have a line with expect_matches_contract() and the entry's name as a
# string literal. Producers are sorted into three lists so a new producer
# can't slip in unnoticed.

# Producers with their output tests in place.
output_tested <- c(
  "qpr_spdats", "bed_unit_utilization", "client_counts", "vets", "vet_active",
  "qpr_ees"
)

# Producers #23 still has to cover. Each PR moves its producers up to
# `output_tested`; this list is empty when the issue closes.
output_pending <- c("prioritization", "data_quality_summary")

# Outside #23's scope. Decide where these belong before 1.0.
output_out_of_scope <- c(
  "data_quality", "project_evaluation", "project_evaluation_mahoning",
  "HMISserve::get_guidance() via aws/process_hmis_serve_data.R"
)

test_that("every contract producer is sorted into one of the three lists", {
  entries <- load_output_contract()$files
  producers <- unique(vapply(entries, function(e) e$producer, ""))
  listed <- c(output_tested, output_pending, output_out_of_scope)

  expect_setequal(producers, listed)
  expect_false(anyDuplicated(listed) > 0)
})

test_that("every file from a tested producer has an expect_matches_contract() line", {
  entries <- load_output_contract()$files
  test_files <- list.files(testthat::test_path(), pattern = "^test-output-.*\\.R$", full.names = TRUE)
  skip_if(length(test_files) == 0, "no output tests found")
  lines <- unlist(lapply(test_files, readLines, warn = FALSE))
  lines <- lines[grepl("expect_matches_contract\\(", lines) & !grepl("^\\s*#", lines)]

  for (e in entries) {
    if (!e$producer %in% output_tested) next
    needle <- paste0("\"", e$name, "\"")
    expect_true(
      any(grepl(needle, lines, fixed = TRUE)),
      info = paste0(e$name, " (", e$producer, ") has no expect_matches_contract() test")
    )
  }
})