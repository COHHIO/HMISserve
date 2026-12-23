# prioritization() on fixtures. Uploads are captured, not sent, and the
# CurrentLivingSituation file it reads through hs_read() comes back empty.
# Run date and today() are both 2026-06-30 (fx_as_of).
#
# Four people in ES, one project:
#   P001 / H001  Adult head of household (36), disabling condition, homeless
#                for over a year, income, a score of 12, fleeing DV
#   P002 / H001  Child (5) in P001's household
#   P003 / H002  Single adult (20), no county recorded, no score
#   P004 / H003  Single adult (50) who is housed -> left off the list
#
# Situation and HousingStatus come from HMISprep, not the HUD export, so the
# fixtures don't have them and the test adds them. HousingStatus is a factor
# with the real levels, in the real order: prioritization() keeps each
# person's lowest level and drops "Housed". Situation is NA text.

prioritization_fixture <- function(relationship = c(1L, 2L, 1L, 1L), scores = NULL) {
  entry <- fx_entry(fx_as_of)
  people <- list(
    PersonalID = fx_ids("P", 4),
    UniqueID = fx_ids("U", 4),
    EnrollmentID = fx_ids("E", 4),
    HouseholdID = c("H001", "H001", "H002", "H003"),
    RelationshipToHoH = relationship,
    AgeAtEntry = c(36L, 5L, 20L, 50L)
  )

  enrollment <- as_pipeline_types(do.call(fx_enrollment, c(
    list(n = 4), people,
    list(
      DisablingCondition = c(1L, 0L, 0L, 0L),
      DateToStreetESSH = c(entry - 400, entry, entry, entry),
      CountyServed = c("Defiance", "Defiance", NA, "Defiance")
    )
  )))
  enrollment$Situation <- NA_character_
  enrollment$HousingStatus <- factor(
    c("Permanent Housing Track", "Permanent Housing Track", "Not referred", "Housed"),
    levels = c(
      "Housed", "Entered RRH", "Permanent Housing Track", "Follow-up needed",
      "No current Entry", "Not referred", "No Entry"
    )
  )

  list(
    co_clients_served = as_pipeline_types(do.call(fx_served, c(list(n = 4), people))),
    Disabilities = fx_disabilities(
      n = 1, EnrollmentID = "E001", PersonalID = "P001",
      DisabilityResponse = 1L, IndefiniteAndImpairs = 1L
    ),
    Enrollment_extra_Client_Exit_HH_CL_AaE = enrollment,
    HealthAndDV = fx_health_dv(
      n = 1, EnrollmentID = "E001", PersonalID = "P001", CurrentlyFleeing = 1L
    ),
    IncomeBenefits = fx_income(
      n = 1, EnrollmentID = "E001", PersonalID = "P001", IncomeFromAnySource = 1L
    ),
    Project = fx_pipeline_project(),
    Referrals = fx_referrals(),
    Scores = scores %||% fx_scores(n = 1, PersonalID = "P001", Score = 12L),
    data_types = HMISprep::data_types
  )
}

run_prioritization <- function(args = prioritization_fixture()) {
  local_fixture_today()
  local_empty_looks()
  capture_uploads(do.call(prioritization, args))
}

list_row <- function(up, person) {
  list <- up[["prioritization.parquet"]]$data
  list[list$PersonalID == person, ]
}

test_that("prioritization publishes exactly the contract's file", {
  up <- run_prioritization()
  expect_named(up, "prioritization.parquet")
})

test_that("prioritization output matches its contract entry", {
  up <- run_prioritization()

  expect_matches_contract(up[["prioritization.parquet"]], "prioritization")
})

test_that("the list holds each household once and leaves off the housed", {
  list <- run_prioritization()[["prioritization.parquet"]]$data

  expect_setequal(list$PersonalID, c("P001", "P003"))
  expect_equal(anyDuplicated(list$HouseholdID), 0)
})

test_that("household figures come from every member of the household", {
  p1 <- list_row(run_prioritization(), "P001")

  expect_equal(p1$HouseholdSize, 2L)
  expect_equal(p1$ProjectType, 0)
  expect_equal(p1$TAY, "No")
  expect_equal(p1$DisabilityInHH, "Yes")
  expect_equal(p1$IncomeFromAnySource, "Yes")
  expect_false(p1$HH_DQ_Issue)
})

test_that("a year on the street with a disabling condition reads Possibly Chronic", {
  up <- run_prioritization()

  expect_equal(as.character(list_row(up, "P001")$ChronicStatus), "Possibly Chronic")
  expect_equal(as.character(list_row(up, "P003")$ChronicStatus), "Not Chronic")
})

test_that("a young single adult is TAY and has an unknown income", {
  p3 <- list_row(run_prioritization(), "P003")
  unknown <- HMIS::hud_translations$`1.8 NoYesReasons for Missing Data`(99)

  expect_equal(p3$TAY, "Yes")
  expect_equal(p3$HouseholdSize, 1L)
  expect_equal(p3$IncomeFromAnySource, as.character(unknown))
  expect_equal(p3$CurrentlyFleeing, "No")
})

test_that("a missing county is filled from the project and flagged", {
  up <- run_prioritization()

  expect_true(list_row(up, "P003")$CountyGuessed)
  expect_equal(list_row(up, "P003")$CountyServed, "Defiance")
  expect_false(list_row(up, "P001")$CountyGuessed)
})

test_that("the DV answer on the enrollment becomes CurrentlyFleeing", {
  expect_equal(list_row(run_prioritization(), "P001")$CurrentlyFleeing, "Yes")
})

test_that("a score is attached only if it's under a year old", {
  up <- run_prioritization()
  expect_equal(list_row(up, "P001")$Score, 12L)
  expect_true(is.na(list_row(up, "P003")$Score))

  old <- fx_scores(n = 1, PersonalID = "P001", Score = 12L, ScoreDate = as.Date("2025-06-01"))
  up_old <- run_prioritization(prioritization_fixture(scores = old))
  expect_true(is.na(list_row(up_old, "P001")$Score))
})

test_that("a household with no head of household gets its oldest member as head", {
  up <- run_prioritization(prioritization_fixture(relationship = c(2L, 2L, 1L, 1L)))
  list <- up[["prioritization.parquet"]]$data

  expect_setequal(list$PersonalID, c("P001", "P003"))
  expect_true(list_row(up, "P001")$HH_DQ_Issue)
  expect_false(list_row(up, "P003")$HH_DQ_Issue)
})

test_that("prioritization aggregates are stable", {
  list <- run_prioritization()[["prioritization.parquet"]]$data

  # Fixture data only: four invented people.
  expect_snapshot_value(
    list[c("PersonalID", "HouseholdSize", "ChronicStatus", "HH_DQ_Issue", "TAY", "Score")],
    style = "json2"
  )
})