# client_counts() on fixtures. Uploads are captured, not sent.
#
# Two projects and two enrollments (run date pinned to fx_as_of, 2026-06-30):
#   E001 / P001  Fixture Shelter (ES), Lake County, living in a place not
#                meant for habitation, still enrolled, with a mental health
#                disability -> counted in mental_health_unsheltered
#   E002 / P002  Fixture RRH (type 13), enrolled in PATH, entered 2026-03-01
#                and exited 2026-05-01 -> the one row of path_referrals
#
# ASSUMPTION to check against the real Enrollment table: qpr_path_to_rrhpsh()
# groups by the R_*PTC referral columns, so the enrollment table must already
# carry them. The fixture adds them (all NA) from fx_referrals().

client_counts_enrollment <- function() {
  entry <- fx_entry(fx_as_of)
  enrollment <- fx_enrollment(
    n = 2,
    ProjectID = c("PRJ001", "PRJ002"),
    ProjectName = c("Fixture Shelter", "Fixture RRH"),
    ProjectType = c(0L, 13L),
    CountyServed = c("Lake", "Defiance"),
    LivingSituation = c(116L, NA),
    ClientEnrolledInPATH = c(NA, 1L),
    EntryDate = c(entry, as.Date("2026-03-01")),
    EntryAdjust = c(entry, as.Date("2026-03-01")),
    ExitDate = as.Date(c(NA, "2026-05-01")),
    ExitAdjust = as.Date(c("2026-06-30", "2026-05-01"))
  )
  referral_cols <- fx_referrals(n = 2)
  referral_cols <- referral_cols[grepl("^R_", names(referral_cols))]
  as_pipeline_types(dplyr::bind_cols(enrollment, referral_cols))
}

client_counts_fixture <- function(...) {
  args <- list(
    Project = fx_pipeline_project(
      n = 2,
      ProjectName = c("Fixture Shelter", "Fixture RRH"),
      ProjectType = c(0L, 13L)
    ),
    Enrollment_extra_Client_Exit_HH_CL_AaE = client_counts_enrollment(),
    Disabilities = fx_disabilities(n = 1, DisabilityType = 9L, DisabilityResponse = 1L),
    Referrals = fx_referrals(),
    rm_dates = fx_rm_dates()
  )
  overrides <- list(...)
  args[names(overrides)] <- overrides
  args
}

run_client_counts <- function(args = client_counts_fixture()) {
  capture_uploads(do.call(client_counts, args))
}

test_that("client_counts publishes exactly the contract's files", {
  up <- run_client_counts()
  expect_setequal(
    names(up),
    paste0(c("project_small", "enrollment_small", "path_referrals",
             "mental_health_unsheltered", "validation"), ".parquet")
  )
})

test_that("client_counts outputs match their contract entries", {
  up <- run_client_counts()

  expect_matches_contract(up[["project_small.parquet"]], "project_small")
  expect_matches_contract(up[["enrollment_small.parquet"]], "enrollment_small")
  expect_matches_contract(up[["path_referrals.parquet"]], "path_referrals")
  expect_matches_contract(up[["mental_health_unsheltered.parquet"]], "mental_health_unsheltered")
  expect_matches_contract(up[["validation.parquet"]], "validation")
})

test_that("project_small and validation cover both projects and enrollments", {
  up <- run_client_counts()

  expect_setequal(up[["project_small.parquet"]]$data$ProjectID, c("PRJ001", "PRJ002"))
  expect_setequal(up[["enrollment_small.parquet"]]$data$EnrollmentID, c("E001", "E002"))
  expect_setequal(up[["validation.parquet"]]$data$EnrollmentID, c("E001", "E002"))
})

test_that("a project with no region is left out of project_small and validation", {
  args <- client_counts_fixture(
    Project = fx_pipeline_project(
      n = 2,
      ProjectName = c("Fixture Shelter", "Fixture RRH"),
      ProjectType = c(0L, 13L),
      ProjectRegion = c(1L, NA)
    )
  )
  up <- run_client_counts(args)

  expect_equal(up[["project_small.parquet"]]$data$ProjectID, "PRJ001")
  expect_equal(up[["validation.parquet"]]$data$EnrollmentID, "E001")
})

test_that("mental health counts the unsheltered client in the listed counties", {
  mh <- run_client_counts()[["mental_health_unsheltered.parquet"]]$data

  expect_equal(nrow(mh), 1)
  expect_equal(mh$n, 1L)
})

test_that("a client served outside the listed counties is not counted", {
  enrollment <- client_counts_enrollment()
  enrollment$CountyServed[1] <- "Defiance"
  up <- run_client_counts(client_counts_fixture(
    Enrollment_extra_Client_Exit_HH_CL_AaE = enrollment
  ))

  expect_equal(nrow(up[["mental_health_unsheltered.parquet"]]$data), 0)
})

test_that("path_referrals reports the PATH client who entered RRH", {
  p <- run_client_counts()[["path_referrals.parquet"]]$data

  expect_equal(nrow(p), 1)
  expect_equal(p$rrhpsh, "RRH")
  expect_equal(p$n, 1L)
  expect_equal(p$PctPATH, "100.00%")
})

test_that("client_counts aggregates are stable", {
  up <- run_client_counts()

  # Fixture data only: two invented clients.
  expect_snapshot_value(up[["path_referrals.parquet"]]$data, style = "json2")
  expect_snapshot_value(up[["mental_health_unsheltered.parquet"]]$data, style = "json2")
})