# qpr_spdats() on fixtures (roadmap #23). Uploads are captured, not sent.
#
# Two enrollments, each with one SPDAT scored before entry:
#   E001 / P001  emergency shelter (counts toward the county average)
#   E002 / P002  RRH (counts toward the PH project table)

qpr_spdats_fixture <- function() {
  list(
    Enrollment_extra_Client_Exit_HH_CL_AaE = fx_enrollment(
      n = 2,
      ProjectID = c("PRJ001", "PRJ002"),
      ProjectName = c("Fixture Shelter", "Fixture RRH"),
      ProjectType = c(0L, 13L)
    ),
    Project = fx_project(
      n = 2,
      ProjectName = c("Fixture Shelter", "Fixture RRH"),
      ProjectType = c(0L, 13L)
    ),
    Regions = tibble::tibble(
      County = "Defiance", Region = 1L, RegionName = "Fixture Region"
    ),
    Scores = fx_scores(n = 2, Score = c(5L, 12L)),
    data_types = HMISprep::data_types
  )
}

run_qpr_spdats <- function(args = qpr_spdats_fixture()) {
  capture_uploads(do.call(qpr_spdats, args))
}

test_that("qpr_spdats publishes exactly the contract's files", {
  up <- run_qpr_spdats()
  expect_setequal(
    names(up),
    c("qpr_spdats_county.parquet", "qpr_spdats_project.parquet")
  )
})

test_that("qpr_spdats outputs match their contract entries", {
  up <- run_qpr_spdats()

  expect_matches_contract(up[["qpr_spdats_county.parquet"]], "qpr_spdats_county")
  expect_matches_contract(up[["qpr_spdats_project.parquet"]], "qpr_spdats_project")
})

test_that("the county table holds the shelter client's score", {
  county <- run_qpr_spdats()[["qpr_spdats_county.parquet"]]$data

  expect_equal(nrow(county), 1)
  expect_equal(county$PersonalID, "P001")
  expect_equal(county$Region, 1L)
  expect_equal(county$Score, 5L)
})

test_that("the project table holds the RRH client's score", {
  project <- run_qpr_spdats()[["qpr_spdats_project.parquet"]]$data

  expect_equal(nrow(project), 1)
  expect_equal(project$PersonalID, "P002")
  expect_equal(project$ProjectName, "Fixture RRH")
  expect_equal(project$ScoreAdjusted, 12)
})

test_that("an RRH client with no score at all is scored 0 in the project table", {
  args <- qpr_spdats_fixture()
  args$Scores <- fx_scores(n = 1) # P001 only; P002 has no score row

  project <- run_qpr_spdats(args)[["qpr_spdats_project.parquet"]]$data

  expect_equal(project$PersonalID, "P002")
  expect_equal(project$ScoreAdjusted, 0)
})

test_that("non-head-of-household enrollments are left out", {
  args <- qpr_spdats_fixture()
  args$Enrollment_extra_Client_Exit_HH_CL_AaE <- fx_enrollment(
    n = 2,
    ProjectID = c("PRJ001", "PRJ002"),
    ProjectName = c("Fixture Shelter", "Fixture RRH"),
    ProjectType = c(0L, 13L),
    RelationshipToHoH = 2L
  )

  up <- run_qpr_spdats(args)

  expect_equal(nrow(up[["qpr_spdats_county.parquet"]]$data), 0)
  expect_equal(nrow(up[["qpr_spdats_project.parquet"]]$data), 0)
})

test_that("qpr_spdats aggregates are stable", {
  up <- run_qpr_spdats()

  # Fixture data only: two invented clients, one row each.
  expect_snapshot_value(
    up[["qpr_spdats_county.parquet"]]$data[c("Region", "Score")],
    style = "json2"
  )
  expect_snapshot_value(
    up[["qpr_spdats_project.parquet"]]$data[c("ProjectName", "ScoreAdjusted")],
    style = "json2"
  )
})