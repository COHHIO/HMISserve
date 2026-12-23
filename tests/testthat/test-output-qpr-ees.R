# qpr_ees() on fixtures. Uploads are captured, not sent.
#
# Three projects and three enrollments (run date 2026-06-30, data goes back to
# 2024-01-01). P001 passes through two of them:
#
#   E001 / P001 / H001  Fixture HP (type 12), 2026-01-05 to 2026-02-10,
#                       exited to a permanent destination
#   E002 / P001 / H002  Fixture Shelter (ES), entered 2026-04-01, still
#                       enrolled -> a return within a year of the HP exit
#   E003 / P002 / H003  Fixture RRH (type 13), entered 2026-03-01, moved in
#                       2026-03-20, exited 2026-06-10 to a permanent destination
#
# Income (E003: $100 at entry, $400 at exit) and one $750 rental assistance
# payment (E003) go through IncomeBenefits and Services_enroll_extras.

qpr_ees_enrollment <- function(hp_entry = "2026-01-05", hp_exit = "2026-02-10") {
  perm <- as.integer(HMISprep::destinations$perm[1])
  as_pipeline_types(fx_enrollment(
    n = 3,
    PersonalID = c("P001", "P001", "P002"),
    UniqueID = c("U001", "U001", "U002"),
    ProjectID = c("PRJ003", "PRJ001", "PRJ002"),
    ProjectName = c("Fixture HP", "Fixture Shelter", "Fixture RRH"),
    ProjectType = c(12L, 0L, 13L),
    EntryDate = as.Date(c(hp_entry, "2026-04-01", "2026-03-01")),
    EntryAdjust = as.Date(c(hp_entry, "2026-04-01", "2026-03-01")),
    ExitDate = as.Date(c(hp_exit, NA, "2026-06-10")),
    ExitAdjust = as.Date(c(hp_exit, "2026-06-30", "2026-06-10")),
    MoveInDate = as.Date(c(NA, NA, "2026-03-20")),
    MoveInDateAdjust = as.Date(c(NA, NA, "2026-03-20")),
    Destination = c(perm, NA, perm)
  ))
}

qpr_ees_fixture <- function(enrollment = qpr_ees_enrollment()) {
  list(
    Enrollment_extra_Client_Exit_HH_CL_AaE = enrollment,
    Project = fx_pipeline_project(
      n = 3,
      ProjectName = c("Fixture Shelter", "Fixture RRH", "Fixture HP"),
      ProjectType = c(0L, 13L, 12L)
    ),
    Services_enroll_extras = fx_services(
      n = 2,
      UniqueID = "U002", PersonalID = "P002", EnrollmentID = "E003", HouseholdID = "H003",
      ProjectName = "Fixture RRH",
      ServiceItemName = c("Rental Assistance", "Case Management"),
      ServiceAmount = c(750, NA),
      ServiceStartDate = as.Date("2026-04-01"),
      ServiceEndDate = as.Date("2026-04-01")
    ),
    destinations = HMISprep::destinations,
    IncomeBenefits = fx_income(
      n = 3,
      EnrollmentID = c("E001", "E003", "E003"),
      PersonalID = c("P001", "P002", "P002"),
      InformationDate = as.Date(c("2026-01-05", "2026-03-01", "2026-06-10")),
      DataCollectionStage = c(1L, 1L, 3L),
      TotalMonthlyIncome = c(0, 100, 400)
    ),
    rm_dates = fx_rm_dates()
  )
}

run_qpr_ees <- function(args = qpr_ees_fixture()) {
  capture_uploads(do.call(qpr_ees, args))
}

test_that("qpr_ees publishes exactly the contract's files", {
  up <- run_qpr_ees()
  expect_setequal(
    names(up),
    paste0(c("qpr_benefits", "qpr_income", "qpr_leavers", "qpr_reentries",
             "qpr_rrh_enterers", "qpr_spending"), ".parquet")
  )
})

test_that("qpr_ees outputs match their contract entries", {
  up <- run_qpr_ees()

  expect_matches_contract(up[["qpr_benefits.parquet"]], "qpr_benefits")
  expect_matches_contract(up[["qpr_income.parquet"]], "qpr_income")
  expect_matches_contract(up[["qpr_leavers.parquet"]], "qpr_leavers")
  expect_matches_contract(up[["qpr_reentries.parquet"]], "qpr_reentries")
  expect_matches_contract(up[["qpr_rrh_enterers.parquet"]], "qpr_rrh_enterers")
  expect_matches_contract(up[["qpr_spending.parquet"]], "qpr_spending")
})

test_that("qpr_leavers groups each head of household's destination", {
  leavers <- run_qpr_ees()[["qpr_leavers.parquet"]]$data
  by_project <- function(col) rlang::set_names(leavers[[col]], leavers$ProjectName)

  expect_equal(nrow(leavers), 3)
  expect_equal(
    by_project("DestinationGroup"),
    c("Fixture HP" = "Permanent", "Fixture RRH" = "Permanent", "Fixture Shelter" = "Still in Program")
  )
  expect_equal(
    by_project("DaysinProject"),
    c("Fixture HP" = 36, "Fixture RRH" = 101, "Fixture Shelter" = 90)
  )
})

test_that("an ES entry within a year of an HP exit to housing is a re-entry", {
  re <- run_qpr_ees()[["qpr_reentries.parquet"]]$data

  expect_equal(nrow(re), 1)
  expect_equal(re$ExitingHP, "Fixture HP")
  expect_equal(re$LatestPermanentProject12, as.Date("2026-02-10"))
  expect_equal(re$EntryDate, as.Date("2026-04-01"))
  expect_true(re$is_reentry)
})

test_that("an entry more than a year after the HP exit is not a re-entry", {
  enrollment <- qpr_ees_enrollment(hp_entry = "2024-12-01", hp_exit = "2025-01-15")
  re <- run_qpr_ees(qpr_ees_fixture(enrollment))[["qpr_reentries.parquet"]]$data

  expect_equal(nrow(re), 1)
  expect_equal(re$LatestPermanentProject12, as.Date("2025-01-15"))
  expect_false(re$is_reentry)
  expect_true(is.na(re$EntryDate))
})

test_that("qpr_rrh_enterers times the move-in and the stay", {
  rrh <- run_qpr_ees()[["qpr_rrh_enterers.parquet"]]$data

  expect_equal(nrow(rrh), 1)
  expect_equal(rrh$ProjectName, "Fixture RRH")
  expect_equal(rrh$DaysToHouse, 19)
  expect_equal(rrh$DaysinProject, 101)
})

test_that("qpr_benefits holds the two heads of household who exited", {
  benefits <- run_qpr_ees()[["qpr_benefits.parquet"]]$data
  rrh_label <- HMIS::hud_translations$`2.02.6 ProjectType`(13)

  expect_setequal(benefits$HouseholdID, c("H001", "H003"))
  expect_equal(benefits$ProjectType[benefits$HouseholdID == "H003"], as.character(rrh_label))
})

test_that("qpr_income compares income at entry with the most recent income", {
  income <- run_qpr_ees()[["qpr_income.parquet"]]$data
  row <- function(hh) income[income$HouseholdID == hh, ]

  expect_equal(nrow(income), 3)
  expect_equal(row("H003")$EntryIncome, 100)
  expect_equal(row("H003")$RecentIncome, 400)
  expect_equal(row("H003")$Difference, 300)
  expect_equal(row("H001")$Difference, 0)
  expect_true(is.na(row("H002")$Difference))
})

test_that("qpr_spending keeps the RRH payment and drops services with no amount", {
  spending <- run_qpr_ees()[["qpr_spending.parquet"]]$data

  expect_equal(nrow(spending), 1)
  expect_equal(spending$ProjectName, "Fixture RRH")
  expect_equal(spending$ServiceAmount, 750)
  expect_equal(spending$ServiceItemName, "Rental Assistance")
})

test_that("qpr_ees aggregates are stable", {
  up <- run_qpr_ees()

  # Fixture data only: two invented clients.
  expect_snapshot_value(up[["qpr_reentries.parquet"]]$data, style = "json2")
  expect_snapshot_value(
    up[["qpr_income.parquet"]]$data[c("HouseholdID", "EntryIncome", "RecentIncome", "Difference")],
    style = "json2"
  )
  expect_snapshot_value(
    up[["qpr_spending.parquet"]]$data[c("PersonalID", "ProjectName", "ServiceAmount", "ServiceItemName")],
    style = "json2"
  )
})