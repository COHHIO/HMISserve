# Run date override (roadmap #21).

test_that("run_date() is today when HMISSERVE_RUN_DATE is unset", {
  withr::local_envvar(HMISSERVE_RUN_DATE = NA)
  expect_equal(run_date(), Sys.Date())
})

test_that("run_date() is today when HMISSERVE_RUN_DATE is empty", {
  withr::local_envvar(HMISSERVE_RUN_DATE = "")
  expect_equal(run_date(), Sys.Date())
})

test_that("run_date() returns the pinned date as a Date", {
  withr::local_envvar(HMISSERVE_RUN_DATE = "2026-06-30")
  expect_identical(run_date(), as.Date("2026-06-30"))
})

test_that("run_date() rejects a value that is not YYYY-MM-DD", {
  for (bad in c("yesterday", "06/30/2026", "2026-02-30")) {
    withr::local_envvar(HMISSERVE_RUN_DATE = bad)
    expect_error(run_date(), "must be YYYY-MM-DD", info = bad)
  }
})