# Family (c), part 2: PATH checks (roadmap #22). Flagging scenarios live in
# helper-dq-scenarios.R.

path_served <- function(...) fx_served(GrantType = "PATH", ...)
exited <- as.Date(dq_exited)

test_that("dq_SOAR_missing_at_exit() flags a PATH adult with no SOAR answer at exit", {
  expect_equal(flag("dq_SOAR_missing_at_exit")$Issue, "Missing Connection with SOAR at Exit")
})

test_that("dq_SOAR_missing_at_exit() also covers SSVF", {
  served <- fx_served(GrantType = "SSVF")
  deps <- fx_income(DataCollectionStage = 3)
  expect_equal(nrow(run_served("dq_SOAR_missing_at_exit", served, IncomeBenefits = deps)), 1)
})

test_that("dq_SOAR_missing_at_exit() accepts an answer, other grants, children and entry", {
  exit_row <- fx_income(DataCollectionStage = 3, ConnectionWithSOAR = 1L)
  expect_clean(run_served("dq_SOAR_missing_at_exit", path_served(), IncomeBenefits = exit_row))

  no_answer <- fx_income(DataCollectionStage = 3)
  expect_clean(run_served("dq_SOAR_missing_at_exit", fx_served(), IncomeBenefits = no_answer))
  expect_clean(run_served("dq_SOAR_missing_at_exit", path_served(AgeAtEntry = 10),
                          IncomeBenefits = no_answer))
  expect_clean(run_served("dq_SOAR_missing_at_exit", path_served(), IncomeBenefits = fx_income()))
})

test_that("dq_incorrect_path_contact_date() flags a first contact after entry", {
  expect_equal(flag("dq_incorrect_path_contact_date")$Issue,
               "No PATH Contact Entered at Entry")
})

test_that("dq_incorrect_path_contact_date() accepts a contact on the entry date", {
  expect_clean(dq_run_any("dq_incorrect_path_contact_date", dq_path_contact("2024-01-01")))
})

test_that("dq_path_enrolled_missing() flags a missing enrollment answer at exit", {
  expect_equal(flag("dq_path_enrolled_missing")$Issue, "Missing PATH Enrollment at Exit")
  blank <- path_served(ExitDate = exited, ClientEnrolledInPATH = NA)
  expect_equal(nrow(run_served("dq_path_enrolled_missing", blank)), 1)
})

test_that("dq_path_enrolled_missing() ignores an answer and open stays", {
  expect_clean(run_served("dq_path_enrolled_missing",
                          path_served(ExitDate = exited, ClientEnrolledInPATH = 1)))
  expect_clean(run_served("dq_path_enrolled_missing", path_served(ClientEnrolledInPATH = 99)))
})

test_that("dq_path_missing_los_res_prior() flags a PATH-enrolled adult with no length of stay", {
  expect_equal(flag("dq_path_missing_los_res_prior")$Issue,
               "Missing Residence Prior Length of Stay (PATH)")
  blank <- fx_served(ClientEnrolledInPATH = 1, LengthOfStay = NA)
  expect_equal(nrow(run_served("dq_path_missing_los_res_prior", blank)), 1)
})

test_that("dq_path_missing_los_res_prior() ignores an answer and unenrolled clients", {
  expect_clean(run_served("dq_path_missing_los_res_prior",
                          fx_served(ClientEnrolledInPATH = 1, LengthOfStay = 4)))
  expect_clean(run_served("dq_path_missing_los_res_prior",
                          fx_served(ClientEnrolledInPATH = 0, LengthOfStay = NA)))
})

test_that("dq_path_no_status_at_exit() flags a missing status date or reason", {
  expect_equal(flag("dq_path_no_status_at_exit")$Issue,
               "PATH Status at Exit Missing or Incomplete")
  no_reason <- path_served(ExitDate = exited, ClientEnrolledInPATH = 0, DateOfPATHStatus = exited)
  expect_equal(nrow(run_served("dq_path_no_status_at_exit", no_reason)), 1)
})

test_that("dq_path_no_status_at_exit() accepts a complete status", {
  enrolled <- path_served(ExitDate = exited, ClientEnrolledInPATH = 1, DateOfPATHStatus = exited)
  expect_clean(run_served("dq_path_no_status_at_exit", enrolled))
  declined <- path_served(ExitDate = exited, ClientEnrolledInPATH = 0, DateOfPATHStatus = exited,
                          ReasonNotEnrolled = 1)
  expect_clean(run_served("dq_path_no_status_at_exit", declined))
})

test_that("dq_path_reason_missing() flags a not-enrolled client with no reason", {
  expect_equal(flag("dq_path_reason_missing")$Issue, "Missing Reason Not PATH Enrolled")
})

test_that("dq_path_reason_missing() ignores a reason and enrolled clients", {
  expect_clean(run_served("dq_path_reason_missing",
                          path_served(ClientEnrolledInPATH = 0, ReasonNotEnrolled = 1)))
  expect_clean(run_served("dq_path_reason_missing", path_served(ClientEnrolledInPATH = 1)))
})

test_that("dq_path_status_determination() flags an answer with no date", {
  expect_equal(flag("dq_path_status_determination")$Issue, "Missing Date of PATH Status")
})

test_that("dq_path_status_determination() ignores a date and an unanswered status", {
  expect_clean(run_served("dq_path_status_determination",
                          path_served(ClientEnrolledInPATH = 1, DateOfPATHStatus = exited)))
  expect_clean(run_served("dq_path_status_determination", path_served()))
})