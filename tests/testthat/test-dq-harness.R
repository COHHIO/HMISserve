# Harness for every DQ check (roadmap #22): output columns, Guidance and Type.
#
# Clean fixtures flag nothing, so column shape is checked for every check, but
# Guidance and Type values are only checked for checks with a flagging scenario
# in helper-dq-scenarios.R. Each family PR adds its scenarios there.

# Checks data_quality() runs: the check_fns loop plus the two it calls itself.
dq_all_checks <- function() {
  grep("^dq_", ls(asNamespace("HMISserve"), all.names = TRUE), value = TRUE)
}

# Columns a check returns beyond vars$we_want.
dq_extra_cols <- list(
  dq_check_eligibility = c("PreviousStreetESSH", "LengthOfStay", "LivingSituation")
)

# Checks that use guidance keys R/guidance.R does not define, so they can't
# run against it. File an issue and remove the entry in the fixing PR.
dq_missing_guidance <- c(
  dq_future_assessment_date = "future_assessment",
  dq_future_harp_date = "future_harp",
  dq_future_homeless_start_date = "future_homeless_start_date",
  dq_future_move_in_date = "future_movein"
)

test_that("every guidance key a check reads exists", {
  keys <- lapply(rlang::set_names(dq_all_checks()), function(fn) {
    src <- deparse(get(fn, envir = asNamespace("HMISserve")))
    sub("guidance\\$", "", unlist(regmatches(src, gregexpr("guidance\\$\\w+", src))))
  })
  missing <- lapply(keys, setdiff, y = names(guidance))
  missing <- unlist(missing[lengths(missing) > 0])

  expect_equal(missing, dq_missing_guidance)
})

test_that("every check returns vars$we_want plus its documented extras", {
  d <- fx_deps_served()
  for (fn in setdiff(dq_all_checks(), names(dq_missing_guidance))) {
    out <- dq_run_any(fn, d)
    expected <- c(make_vars()$we_want, dq_extra_cols[[fn]])
    expect_identical(sort(names(out)), sort(expected), label = paste(fn, "columns"))
  }
})

test_that("flagged rows carry Guidance and an allowed Type", {
  for (fn in names(dq_flags)) {
    out <- dq_run_any(fn, dq_flags[[fn]]())
    expect_gt(nrow(out), 0, label = paste(fn, "rows"))
    expect_true(all(!is.na(out$Guidance) & nzchar(out$Guidance)), label = paste(fn, "Guidance"))
    expect_true(all(out$Type %in% c("High Priority", "Error", "Warning")), label = paste(fn, "Type"))
  }
})