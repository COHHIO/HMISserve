# bed_unit_utilization() on fixtures. Uploads are captured, not sent.
#
# One emergency shelter with a 10-bed, 4-unit inventory (household type 3, so
# units count households) and one household of two people, entered
# 2026-04-01 and still enrolled. The run date is pinned to fx_as_of
# (2026-06-30), so the 24-month window runs Jun2024 to May2026.
#
# Expected numbers, worked by hand:
#   current   2 clients / 10 beds = 20%, 1 household / 4 units = 25%
#   bed use   May 62 nights / 310 bed-days, Apr 60 / 300  -> 0.2 both months
#   unit use  head of household only; the stay is cut off at the end of the
#             window, so May is 30 / 124 and Apr is 30 / 120

bed_unit_fixture <- function(enrollment = bed_unit_enrollment()) {
  list(
    Project = fx_pipeline_project(),
    Inventory = fx_inventory(HouseholdType = 3L, UnitInventory = 4L, BedInventory = 10L),
    Enrollment_extra_Client_Exit_HH_CL_AaE = as_pipeline_types(enrollment),
    rm_dates = fx_rm_dates(),
    data_types = HMISprep::data_types
  )
}

bed_unit_enrollment <- function() {
  fx_enrollment(n = 2, HouseholdID = "H001", RelationshipToHoH = c(1L, 2L))
}

run_bed_unit <- function(args = bed_unit_fixture()) {
  capture_uploads(do.call(bed_unit_utilization, args))
}

test_that("bed_unit_utilization publishes exactly the contract's files", {
  up <- run_bed_unit()
  expect_setequal(
    names(up),
    paste0(c("utilization", "utilization_unit", "utilization_bed",
             "utilization_beds", "utilization_clients"), ".parquet")
  )
})

test_that("bed_unit_utilization outputs match their contract entries", {
  up <- run_bed_unit()

  expect_matches_contract(up[["utilization.parquet"]], "utilization")
  expect_matches_contract(up[["utilization_unit.parquet"]], "utilization_unit")
  expect_matches_contract(up[["utilization_bed.parquet"]], "utilization_bed")
  expect_matches_contract(up[["utilization_beds.parquet"]], "utilization_beds")
  expect_matches_contract(up[["utilization_clients.parquet"]], "utilization_clients")
})

test_that("month columns are the 24 months before the run date", {
  withr::local_envvar(HMISSERVE_RUN_DATE = as.character(fx_as_of))
  up <- run_bed_unit()
  months <- names(nth_Month(1:24))

  expect_equal(months[1], "May2026")
  expect_equal(months[24], "Jun2024")
  for (file in c("utilization_unit", "utilization_bed", "utilization_clients")) {
    expect_equal(month_cols(up[[paste0(file, ".parquet")]]$data), months, label = file)
  }
})

test_that("current utilization counts people and households still enrolled", {
  u <- run_bed_unit()[["utilization.parquet"]]$data

  expect_equal(nrow(u), 1)
  expect_equal(u$ProjectID, "PRJ001")
  expect_equal(u$BedCount, 10L)
  expect_equal(u$UnitCount, 4L)
  expect_equal(u$Clients, 2L)
  expect_equal(u$Households, 1L)
  expect_equal(u$BedUtilization, "20%")
  expect_equal(u$UnitUtilization, "25%")
})

test_that("bed utilization by month follows bed nights over bed capacity", {
  bed <- run_bed_unit()[["utilization_bed.parquet"]]$data

  expect_equal(bed$May2026, 62 / 310)
  expect_equal(bed$Apr2026, 60 / 300)
  other <- setdiff(month_cols(bed), c("May2026", "Apr2026"))
  expect_true(all(unlist(bed[other]) == 0))
})

test_that("unit utilization by month counts the head of household only", {
  unit <- run_bed_unit()[["utilization_unit.parquet"]]$data

  expect_equal(unit$May2026, 30 / 124)
  expect_equal(unit$Apr2026, 30 / 120)
  other <- setdiff(month_cols(unit), c("May2026", "Apr2026"))
  expect_true(all(unlist(unit[other]) == 0))
})

test_that("an enrollment that exited before the window changes nothing", {
  entry <- fx_entry(fx_as_of)
  enrollment <- fx_enrollment(
    n = 3,
    HouseholdID = c("H001", "H001", "H003"),
    RelationshipToHoH = c(1L, 2L, 1L),
    EntryDate = c(entry, entry, as.Date("2023-12-01")),
    EntryAdjust = c(entry, entry, as.Date("2023-12-01")),
    ExitDate = as.Date(c(NA, NA, "2024-01-15")),
    ExitAdjust = as.Date(c("2026-06-30", "2026-06-30", "2024-01-15"))
  )
  up <- run_bed_unit(bed_unit_fixture(enrollment))

  u <- up[["utilization.parquet"]]$data
  expect_equal(u$Clients, 2L)
  expect_equal(u$Households, 1L)
  expect_equal(up[["utilization_bed.parquet"]]$data$May2026, 62 / 310)
  expect_equal(nrow(up[["utilization_clients.parquet"]]$data), 2)
})

test_that("bed_unit_utilization aggregates are stable", {
  up <- run_bed_unit()

  # Fixture data only: one invented project, two invented clients.
  expect_snapshot_value(up[["utilization.parquet"]]$data, style = "json2")
  expect_snapshot_value(
    up[["utilization_bed.parquet"]]$data[c("ProjectName", "Apr2026", "May2026")],
    style = "json2"
  )
})