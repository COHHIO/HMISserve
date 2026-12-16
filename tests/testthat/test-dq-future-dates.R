# Family (d): the future-date checks. Each reads a Looker file through
# hs_read(), which dq_run_any() mocks. With no rows in the Look, a check
# returns nothing; the Look is the whole input, so the "clean" case is an
# empty Look or, for checks that filter on today(), a date that isn't future.

future_checks <- list(
  dq_future_assessment_date = list(look = "Future_Assessments", date = "AssessmentDate",
                                   issue = "Future Assessment Date"),
  dq_future_entry_date = list(look = "Future_Entry", date = NULL,
                              issue = "Future Entry Date"),
  dq_future_exit_date = list(look = "Future_Exits", date = "ExitDate",
                             issue = "Future Exit Date"),
  dq_future_harp_date = list(look = "Future_HARP", date = "AssessmentDate",
                             issue = "Future HARP Date"),
  dq_future_homeless_start_date = list(look = "Future_ApproxHomelessDate", date = NULL,
                                       issue = "Future Approximate Date Homeless"),
  dq_future_move_in_date = list(look = "Future_MoveInDate", date = "MoveInDate",
                                issue = "Future Move-In Date")
)

test_that("each future-date check flags the row its Look returns", {
  for (fn in names(future_checks)) {
    out <- flag(fn)
    expect_equal(nrow(out), 1, label = paste(fn, "rows"))
    expect_equal(unique(out$Issue), future_checks[[fn]]$issue, label = fn)
    expect_equal(unique(out$Type), "Error", label = fn)
  }
})

test_that("each future-date check returns nothing when its Look is empty", {
  for (fn in names(future_checks)) {
    expect_clean(dq_run_any(fn, dq_with(fx_served())))
  }
})

test_that("assessment and move-in checks drop dates that aren't in the future", {
  out <- dq_run_any("dq_future_assessment_date", dq_with_looks(list(
    Future_Assessments = dq_look(AssessmentDate = dq_past)
  )))
  expect_clean(out)

  out <- dq_run_any("dq_future_move_in_date", dq_with_looks(list(
    Future_MoveInDate = dq_look(MoveInDate = dq_past, CreatedDate = dq_past, EntryDate = dq_past)
  )))
  expect_clean(out)
})

test_that("entry, harp, move-in and homeless-start checks report the added date as EntryDate", {
  expect_equal(flag("dq_future_entry_date")$EntryDate, dq_past)
  expect_equal(flag("dq_future_harp_date")$EntryDate, dq_past)
  expect_equal(flag("dq_future_homeless_start_date")$EntryDate, dq_past)
  expect_equal(flag("dq_future_move_in_date")$EntryDate, dq_past)
})

test_that("exit and assessment checks keep the enrollment's own columns", {
  for (fn in c("dq_future_exit_date", "dq_future_assessment_date")) {
    out <- flag(fn)
    expect_equal(out$EnrollmentID, fx_served()$EnrollmentID, label = fn)
    expect_equal(out$ProjectType, fx_served()$ProjectType, label = fn)
  }
})

test_that("an exit Look row for an enrollment that wasn't served is dropped", {
  deps <- dq_with_looks(list(Future_Exits = dq_look(ExitDate = dq_future)))
  deps$looks$Future_Exits$EnrollmentID <- "NOT-SERVED"
  expect_clean(dq_run_any("dq_future_exit_date", deps))
})

test_that("harp and homeless-start rows for an unknown project name are dropped", {
  for (fn in c("dq_future_harp_date", "dq_future_homeless_start_date")) {
    deps <- dq_flags[[fn]]()
    deps$looks[[1]]$ProjectName <- "No Such Project"
    expect_clean(dq_run_any(fn, deps))
  }
})