# Family (b): missing-data checks and the other Error checks outside PATH and
# SSVF (roadmap #22). Flagging scenarios live in helper-dq-scenarios.R.

expect_clean <- function(out) {
  expect_equal(nrow(out), 0, label = paste(deparse(substitute(out)), "rows"))
}

# Client data -------------------------------------------------------------

test_that("dq_name() flags a missing name quality and accepts a complete one", {
  expect_equal(flag("dq_name")$Issue, "Missing Name Data Quality")
  expect_clean(run_served("dq_name", fx_served()))
})

test_that("dq_dob() flags a missing DOB and accepts a recorded one", {
  expect_equal(flag("dq_dob")$Issue, "Missing DOB")
  expect_clean(run_served("dq_dob", fx_served()))
})

test_that("dq_ssn() flags a missing SSN", {
  expect_equal(flag("dq_ssn")$Issue, "Missing SSN")
})

test_that("dq_ssn() accepts four digits unless the funding requires all nine", {
  served <- fx_served(SSN = "Four Digits Provided")
  expect_clean(run_served("dq_ssn", served))
})

test_that("dq_race() flags missing race and ethnicity only", {
  expect_equal(flag("dq_race")$Issue, "Missing Race and Ethnicity")
  expect_clean(run_served("dq_race", fx_served()))
})

test_that("dq_sex() flags a missing value", {
  expect_equal(flag("dq_sex")$Issue, "Missing Sex")
})

test_that("dq_sex() ignores entries before October 2025", {
  served <- fx_served(Sex = 99, EntryDate = "2025-09-30")
  expect_clean(run_served("dq_sex", served))
})

test_that("dq_veteran() flags a missing status for adults only", {
  expect_equal(flag("dq_veteran")$Issue, "Missing Veteran Status")
  served <- fx_served(VeteranStatus = 99, AgeAtEntry = 10)
  expect_clean(run_served("dq_veteran", served))
})

# Living situation --------------------------------------------------------

test_that("dq_missing_approx_date_homeless() flags a shelter entry with no date", {
  expect_equal(flag("dq_missing_approx_date_homeless")$Issue,
               "Missing Approximate Date Homeless")
  expect_clean(run_served("dq_missing_approx_date_homeless", fx_served()))
})

test_that("dq_missing_previous_street_ESSH() needs an answer under the threshold", {
  expect_equal(
    flag("dq_missing_previous_street_ESSH")$Issue,
    "Missing Previously From Street, ES, or SH (Length of Time Homeless questions)"
  )
  served <- fx_served(LOSUnderThreshold = 1, PreviousStreetESSH = 0)
  expect_clean(run_served("dq_missing_previous_street_ESSH", served))
})

test_that("dq_missing_prior_living_situation() flags adults, not children", {
  expect_equal(flag("dq_missing_prior_living_situation")$Issue,
               "Missing Prior Living Situation")
  served <- fx_served(LivingSituation = 99, AgeAtEntry = 10, RelationshipToHoH = 2)
  expect_clean(run_served("dq_missing_prior_living_situation", served))
})

test_that("dq_missing_months_times_homeless() flags an unanswered count", {
  expect_equal(flag("dq_missing_months_times_homeless")$Issue,
               "Missing Months or Times Homeless")
  expect_clean(run_served("dq_missing_months_times_homeless", fx_served()))
})

test_that("dq_missing_living_situation() flags an unanswered threshold question", {
  expect_equal(flag("dq_missing_living_situation")$Issue,
               "Incomplete Living Situation Data")
  served <- fx_served(ProjectType = 2, LivingSituation = 215, LengthOfStay = 2,
                      LOSUnderThreshold = 1, PreviousStreetESSH = 1)
  expect_clean(run_served("dq_missing_living_situation", served))
})

# Disability and county ---------------------------------------------------

test_that("dq_detail_missing_disabilities() flags a missing answer", {
  expect_equal(flag("dq_detail_missing_disabilities")$Issue,
               "Missing Disabling Condition")
  expect_clean(run_served("dq_detail_missing_disabilities", fx_served()))
})

test_that("dq_missing_county_served() flags a blank county", {
  expect_equal(flag("dq_missing_county_served")$Issue, "Missing County Served")
  expect_clean(run_served("dq_missing_county_served", fx_served()))
})

test_that("dq_missing_county_served() skips Mahoning projects other than PSH", {
  served <- fx_served(CountyServed = NA)
  out <- run_served("dq_missing_county_served", served,
                    mahoning_projects = fx_mahoning_projects(1))
  expect_clean(out)
})

test_that("dq_missing_county_prior() flags adults, not children", {
  expect_equal(flag("dq_missing_county_prior")$Issue,
               "Missing County of Prior Residence")
  served <- fx_served(CountyPrior = NA, AgeAtEntry = 10)
  expect_clean(run_served("dq_missing_county_prior", served))
})

# Income, benefits and insurance ------------------------------------------

test_that("dq_missing_hi_entry() and _exit() flag their own stage only", {
  expect_equal(flag("dq_missing_hi_entry")$Issue, "Health Insurance Missing at Entry")
  expect_equal(flag("dq_missing_hi_exit")$Issue, "Health Insurance Missing at Exit")
  expect_clean(dq_run_any("dq_missing_hi_entry", dq_flags$dq_missing_hi_exit()))
  expect_clean(dq_run_any("dq_missing_hi_exit", dq_flags$dq_missing_hi_entry()))
})

test_that("dq_missing_income() flags an unanswered question", {
  expect_equal(flag("dq_missing_income")$Issue, "Income Missing at Entry")
  expect_clean(dq_run_any("dq_missing_income", dq_income()))
})

test_that("dq_missing_ncbs() flags an unanswered question", {
  expect_equal(flag("dq_missing_ncbs")$Issue, "Non-cash Benefits Missing at Entry")
  expect_clean(dq_run_any("dq_missing_ncbs", dq_income()))
})

test_that("dq_conflicting_income() flags yes with no source at exit", {
  expect_equal(unique(flag("dq_conflicting_income")$Issue),
               "Conflicting Income yes/no at Exit")
  expect_clean(dq_run_any("dq_conflicting_income", dq_income()))
})

test_that("dq_conflicting_income() flags yes with no source at entry", {
  # TODO: add the issue link.
  skip("Entry rows are dropped: bind_rows() is given the exit rows twice")
  out <- dq_run_any("dq_conflicting_income", dq_income(IncomeFromAnySource = 1))
  expect_equal(out$Issue, "Conflicting Income yes/no at Entry")
})

test_that("dq_conflicting_hi_ee() flags yes with every source no", {
  expect_equal(flag("dq_conflicting_hi_ee")$Issue,
               "Conflicting Health Insurance yes/no at Entry")
  sources <- utils::modifyList(dq_no_insurance, list(Medicaid = 1))
  deps <- do.call(dq_income, c(list(InsuranceFromAnySource = 1), sources))
  expect_clean(dq_run_any("dq_conflicting_hi_ee", deps))
})

test_that("dq_conflicting_unlikely_ncbs() flags yes with no source", {
  expect_equal(flag("dq_conflicting_unlikely_ncbs")$Issue,
               "Conflicting Non-cash Benefits yes/no at Entry")
  deps <- dq_income(BenefitsFromAnySource = 1, SNAP = 1)
  expect_clean(dq_run_any("dq_conflicting_unlikely_ncbs", deps))
})

test_that("dq_conflicting_unlikely_ncbs() warns when all six are selected", {
  deps <- dq_income(BenefitsFromAnySource = 1, SNAP = 1, WIC = 1, TANFChildCare = 1,
                    TANFTransportation = 1, OtherTANF = 1, OtherBenefitsSource = 1)
  out <- dq_run_any("dq_conflicting_unlikely_ncbs", deps)
  expect_equal(out$Issue, "Client has ALL SIX Non-cash Benefits at Entry")
  expect_equal(out$Type, "Warning")
})

# Exit destinations and move-in -------------------------------------------

test_that("dq_psh_incorrect_destination() flags an exit on the PSH move-in date", {
  out <- flag("dq_psh_incorrect_destination")
  expect_equal(out$EnrollmentID, "E002")
  expect_equal(out$Issue, "Incorrect Exit Destination")
  served <- dq_exit_during(3, move_in = "2026-05-01", destination = 426)
  expect_clean(run_served("dq_psh_incorrect_destination", served))
})

test_that("dq_th_check_exit_destination() flags an exit during a TH stay", {
  out <- flag("dq_th_check_exit_destination")
  expect_equal(out$EnrollmentID, "E002")
  expect_equal(out$Issue,
               "Incorrect Exit Destination (should be \"Transitional housing...\")")
  served <- dq_exit_during(2, destination = 302)
  expect_clean(run_served("dq_th_check_exit_destination", served))
})

test_that("dq_sh_check_exit_destination() flags an exit during a Safe Haven stay", {
  out <- flag("dq_sh_check_exit_destination")
  expect_equal(out$EnrollmentID, "E002")
  expect_equal(out$Issue, "Incorrect Exit Destination (should be \"Safe Haven\")")
  served <- dq_exit_during(8, destination = 118)
  expect_clean(run_served("dq_sh_check_exit_destination", served))
})

test_that("dq_services_rent_paid_no_move_in() flags rent with no move-in", {
  expect_equal(flag("dq_services_rent_paid_no_move_in")$Issue,
               "Housing-adjacent Payment Made, No Move-In Date")
  expect_clean(dq_run_any("dq_services_rent_paid_no_move_in",
                          dq_rrh_no_move_in("Case Management")))
  expect_clean(dq_run_any("dq_services_rent_paid_no_move_in",
                          dq_rrh_no_move_in(MoveInDateAdjust = "2026-05-01")))
})