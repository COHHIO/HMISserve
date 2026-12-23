# vets() on fixtures. Uploads are captured, not sent. See
# helper-output-veterans.R for the four veterans.
#
# Current veterans in ES: P001 (has a plan, expected date after the run date)
# and P004 (no plan). P002 is in RRH, which the engagement counts leave out,
# and P003 exited before the run date.

vets_fixture <- function() {
  list(
    Client = fx_vet_client(),
    Enrollment_extra_Client_Exit_HH_CL_AaE = fx_vet_enrollment(),
    Project = fx_vet_projects(),
    VeteranCE = fx_veteran_ce(),
    tay = fx_tay()
  )
}

run_vets <- function(args = vets_fixture()) {
  local_fixture_today()
  capture_uploads(do.call(vets, args))
}

test_that("vets publishes exactly the contract's files", {
  up <- run_vets()
  expect_setequal(names(up), c("vets_current.parquet", "current_tay_hohs.parquet"))
})

test_that("vets outputs match their contract entries", {
  up <- run_vets()

  # The two plan columns come from pivot_wider(), so their order depends on
  # which status the first project has; compare columns without order.
  expect_matches_contract(up[["vets_current.parquet"]], "vets_current", ignore_order = TRUE)
  expect_matches_contract(up[["current_tay_hohs.parquet"]], "current_tay_hohs")
})

test_that("vets_current counts current veterans and their housing plans by project", {
  v <- run_vets()[["vets_current.parquet"]]$data

  expect_equal(nrow(v), 1)
  expect_equal(v$ProjectName, "Fixture Shelter")
  expect_equal(v$ProjectType, 0)
  expect_equal(v$ProjectRegion, 1)
  expect_equal(v$HasCurrentHousingPlan, 1L)
  expect_equal(v$NoCurrentHousingPlan, 1L)
  expect_equal(v$Veterans, 2L)
  expect_equal(v$Summary, "1 of these veterans has a current Housing Plan")
})

test_that("a plan that expired before the run date doesn't count", {
  args <- vets_fixture()
  args$VeteranCE$ExpectedPHDate[1] <- as.Date("2026-06-01")

  v <- run_vets(args)[["vets_current.parquet"]]$data

  expect_equal(v$HasCurrentHousingPlan, 0L)
  expect_equal(v$NoCurrentHousingPlan, 2L)
  expect_equal(v$Summary, "None of these veterans have current Housing Plans")
})

test_that("current_tay_hohs reports the youth household's plan", {
  t <- run_vets()[["current_tay_hohs.parquet"]]$data

  expect_equal(nrow(t), 1)
  expect_equal(t$ProjectName, "Fixture Shelter")
  expect_equal(t$TAYHHs, 1)
  expect_equal(t$HasPlan, 1)
  expect_equal(t$Summary, "This Transition Aged Youth household has a current Housing Plan!")
})

test_that("vets aggregates are stable", {
  up <- run_vets()

  # Fixture data only: four invented veterans.
  expect_snapshot_value(up[["vets_current.parquet"]]$data, style = "json2")
  expect_snapshot_value(up[["current_tay_hohs.parquet"]]$data, style = "json2")
})