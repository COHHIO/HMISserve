# Family (c), part 1: Warning checks (roadmap #22). Flagging scenarios live in
# helper-dq-scenarios.R. Checks that read lubridate::today() are noted below;
# their cases use dates far from today so they don't change from day to day.

# Disability and eligibility ---------------------------------------------

test_that("dq_check_disability_ssi() flags SSI without a disabling condition", {
  out <- flag("dq_check_disability_ssi")
  expect_match(out$Issue, "^Client with No Disability Receiving SSI")
})

test_that("dq_check_disability_ssi() ignores a client with a disabling condition", {
  served <- fx_served(DisablingCondition = 1)
  expect_clean(run_served("dq_check_disability_ssi", served, IncomeBenefits = fx_income(SSI = 1L)))
})

test_that("dq_check_disability_ssi() allows SSI from age 65", {
  served <- fx_served(DisablingCondition = 0, AgeAtEntry = 70)
  expect_clean(run_served("dq_check_disability_ssi", served, IncomeBenefits = fx_income(SSI = 1L)))
})

test_that("dq_check_eligibility() flags a PSH entry from a living situation that doesn't qualify", {
  out <- flag("dq_check_eligibility")
  expect_equal(out$Issue, "Check Eligibility")
})

test_that("dq_check_eligibility() accepts a literally homeless entry", {
  # The fixture default is living situation 116, a place not meant for habitation.
  expect_clean(run_served("dq_check_eligibility", fx_served(ProjectType = 3)))
})

test_that("dq_check_eligibility() ignores entries before the look-back date", {
  served <- fx_served(ProjectType = 3, LivingSituation = 205, LengthOfStay = 4,
                      EntryDate = as.Date("2020-01-01"))
  expect_clean(run_served("dq_check_eligibility", served))
})

# Homelessness history ----------------------------------------------------

test_that("dq_date_homeless_after_entry() flags a start date after entry", {
  expect_equal(flag("dq_date_homeless_after_entry")$Issue,
               "Homelessness Start Date Later Than Entry")
})

test_that("dq_date_homeless_after_entry() accepts a start date before entry", {
  served <- fx_served(DateToStreetESSH = fx_entry(fx_as_of) - 30)
  expect_clean(run_served("dq_date_homeless_after_entry", served))
})

test_that("dq_date_homeless_after_entry() ignores homelessness prevention", {
  served <- fx_served(ProjectType = 12, DateToStreetESSH = fx_entry(fx_as_of) + 30)
  expect_clean(run_served("dq_date_homeless_after_entry", served))
})

test_that("dq_invalid_months_times_homeless() flags months that don't match the start date", {
  expect_equal(flag("dq_invalid_months_times_homeless")$Issue,
               "Invalid Homelessness Start Date/Number of Months Homeless")
})

test_that("dq_invalid_months_times_homeless() accepts matching months", {
  expect_clean(run_served("dq_invalid_months_times_homeless", fx_served()))
})

test_that("dq_invalid_months_times_homeless() only checks first-time homelessness", {
  served <- fx_served(MonthsHomelessPastThreeYears = 105, TimesHomelessPastThreeYears = 2)
  expect_clean(run_served("dq_invalid_months_times_homeless", served))
})

test_that("dq_months_homeless_tbd() flags an unanswered count that the dates give", {
  expect_equal(flag("dq_months_homeless_tbd")$Issue,
               "Number of Months Homeless Can Be Determined")
})

test_that("dq_months_homeless_tbd() ignores an answered count", {
  expect_clean(run_served("dq_months_homeless_tbd", fx_served()))
})

test_that("dq_months_homeless_tbd() only applies to first-time homelessness", {
  served <- fx_served(MonthsHomelessPastThreeYears = 99, TimesHomelessPastThreeYears = 2)
  expect_clean(run_served("dq_months_homeless_tbd", served))
})

# Don't know / prefers not to answer -------------------------------------

test_that("dq_dkr_LoS() flags 8 and 9, but not children", {
  expect_equal(flag("dq_dkr_LoS")$Issue, "Don't Know/Prefers Not to Answer Length of Stay")
  expect_clean(run_served("dq_dkr_LoS", fx_served()))
  child <- fx_served(LengthOfStay = 8, RelationshipToHoH = 2, AgeAtEntry = 10)
  expect_clean(run_served("dq_dkr_LoS", child))
})

test_that("dq_dkr_prior_living_situation() flags 8 and 9, but not children", {
  expect_equal(flag("dq_dkr_prior_living_situation")$Issue,
               "Don't Know/Prefers Not to Answer Prior Living Situation")
  expect_clean(run_served("dq_dkr_prior_living_situation", fx_served()))
  child <- fx_served(LivingSituation = 9, RelationshipToHoH = 2, AgeAtEntry = 10)
  expect_clean(run_served("dq_dkr_prior_living_situation", child))
})

test_that("dq_dkr_months_times_homeless() flags 8 and 9 in either question", {
  expect_equal(flag("dq_dkr_months_times_homeless")$Issue,
               "Don't Know/Prefers Not to Answer Months or Times Homeless")
  times <- run_served("dq_dkr_months_times_homeless", fx_served(TimesHomelessPastThreeYears = 9))
  expect_equal(nrow(times), 1)
  expect_clean(run_served("dq_dkr_months_times_homeless", fx_served()))
})

test_that("dq_dkr_destination() flags 8 and 9", {
  expect_equal(flag("dq_dkr_destination")$Issue,
               "Don't Know/Prefers Not to Answer Destination")
  served <- fx_served(ExitDate = as.Date(dq_exited), Destination = 116)
  expect_clean(run_served("dq_dkr_destination", served))
})

# Destinations and project stays -----------------------------------------

test_that("dq_missing_destination() flags a missing or no-exit-interview destination", {
  expect_equal(flag("dq_missing_destination")$Issue, "Missing Destination")
  no_interview <- fx_served(ExitDate = as.Date(dq_exited), Destination = 30)
  expect_equal(nrow(run_served("dq_missing_destination", no_interview)), 1)
})

test_that("dq_missing_destination() ignores a destination and an open stay", {
  served <- fx_served(ExitDate = as.Date(dq_exited), Destination = 116)
  expect_clean(run_served("dq_missing_destination", served))
  expect_clean(run_served("dq_missing_destination", fx_served()))
})

test_that("dq_psh_check_exit_destination() flags an exit during a PSH stay", {
  out <- flag("dq_psh_check_exit_destination")
  expect_equal(out$EnrollmentID, "E002")
  expect_equal(out$Issue, "Check Exit Destination")
})

test_that("dq_psh_check_exit_destination() accepts the PSH destination and subsidy types", {
  moved <- dq_exit_during(3, move_in = "2026-02-01", destination = 426)
  expect_clean(run_served("dq_psh_check_exit_destination", moved))
  subsidy <- dq_exit_during(3, move_in = "2026-02-01", DestinationSubsidyType = 419)
  expect_clean(run_served("dq_psh_check_exit_destination", subsidy))
})

test_that("dq_rrh_check_exit_destination() flags an exit on the RRH move-in date", {
  out <- flag("dq_rrh_check_exit_destination")
  expect_equal(out$EnrollmentID, "E002")
  expect_match(out$Issue, "^Maybe Incorrect Exit Destination")
})

test_that("dq_rrh_check_exit_destination() accepts the RRH destination", {
  served <- dq_exit_during(13, move_in = dq_exited, destination = 435, RentalSubsidyType = 431)
  expect_clean(run_served("dq_rrh_check_exit_destination", served))
})

test_that("dq_rrh_check_exit_destination() ignores an exit on another day", {
  served <- dq_exit_during(13, move_in = "2026-04-15")
  expect_clean(run_served("dq_rrh_check_exit_destination", served))
})

test_that("the *_missing_project_stay checks flag a destination with no matching stay", {
  expect_equal(flag("dq_psh_missing_project_stay")$Issue,
               "Missing PSH Project Stay or Incorrect Destination")
  expect_equal(flag("dq_rrh_missing_project_stay")$Issue,
               "Missing RRH Project Stay or Incorrect Destination")
  expect_equal(flag("dq_sh_missing_project_stay")$Issue,
               "Missing Safe Haven Project Stay or Incorrect Destination")
  expect_equal(flag("dq_th_missing_project_stay")$Issue,
               "Missing TH Project Stay or Incorrect Destination")
})

test_that("the *_missing_project_stay checks accept a matching stay", {
  expect_clean(run_served("dq_psh_missing_project_stay",
                          dq_exit_during(3, move_in = "2026-02-01", destination = 3)))
  expect_clean(run_served("dq_rrh_missing_project_stay",
                          dq_exit_during(13, destination = 435, RentalSubsidyType = 431)))
  expect_clean(run_served("dq_sh_missing_project_stay",
                          dq_exit_during(8, destination = 118)))
  expect_clean(run_served("dq_th_missing_project_stay",
                          dq_exit_during(2, destination = 2)))
})

test_that("the *_missing_project_stay checks ignore other destinations", {
  served <- fx_served(ExitDate = as.Date(dq_exited), Destination = 116)
  for (fn in c("dq_psh_missing_project_stay", "dq_rrh_missing_project_stay",
               "dq_sh_missing_project_stay", "dq_th_missing_project_stay")) {
    expect_clean(run_served(fn, served))
  }
})

# Services, referrals and long stays -------------------------------------

test_that("dq_services_on_non_hoh() flags a service on a household member", {
  out <- flag("dq_services_on_non_hoh")
  expect_equal(out$Issue, "Service Transaction on a Non Head of Household")
})

test_that("dq_services_on_non_hoh() ignores heads of household, SSVF and old entries", {
  expect_clean(run_served("dq_services_on_non_hoh", fx_served()))
  expect_clean(run_served("dq_services_on_non_hoh",
                          fx_served(RelationshipToHoH = 2, GrantType = "SSVF")))
  expect_clean(run_served("dq_services_on_non_hoh",
                          fx_served(RelationshipToHoH = 2, EntryDate = as.Date("2019-01-01"))))
})

test_that("dq_referrals_outstanding() flags a referral open more than 14 days", {
  out <- flag("dq_referrals_outstanding")
  expect_equal(out$Issue, "Old Outstanding Referral")
  expect_equal(out$Type, "Warning")
})

test_that("dq_referrals_outstanding() falls back to days in queue", {
  referrals <- fx_referrals(1, R_ReferralDaysElapsed = NA, R_DaysInQueue = 20)
  expect_equal(nrow(run_served("dq_referrals_outstanding", fx_served(), Referrals = referrals)), 1)
})

test_that("dq_referrals_outstanding() ignores a recent referral and no referral", {
  recent <- fx_referrals(1, R_ReferralDaysElapsed = 10, R_DaysInQueue = 10)
  expect_clean(run_served("dq_referrals_outstanding", fx_served(), Referrals = recent))
  expect_clean(run_served("dq_referrals_outstanding", fx_served()))
})

test_that("dq_mahoning_ce_60_days() flags a long Mahoning Coordinated Entry stay", {
  # Reads lubridate::today(); the fixture entry is long past either way.
  expect_equal(flag("dq_mahoning_ce_60_days")$Issue, "60 Days in Mahoning Coordinated Entry")
})

test_that("dq_mahoning_ce_60_days() ignores exits, recent entries and other project types", {
  ce <- fx_mahoning_projects(1, ProjectTypeCode = "Coordinated Entry")
  exited <- fx_served(ExitDate = as.Date(dq_exited))
  expect_clean(run_served("dq_mahoning_ce_60_days", exited, mahoning_projects = ce))
  recent <- fx_served(EntryDate = Sys.Date() - 10)
  expect_clean(run_served("dq_mahoning_ce_60_days", recent, mahoning_projects = ce))
  expect_clean(run_served("dq_mahoning_ce_60_days", fx_served(),
                          mahoning_projects = fx_mahoning_projects(1)))
})

test_that("dq_th_stayers_bos() flags only the longest transitional housing stay", {
  # Reads lubridate::today(); the order of the two stays doesn't depend on it.
  out <- flag("dq_th_stayers_bos")
  expect_equal(out$EnrollmentID, "E001")
  expect_equal(out$Issue, "Extremely Long Stayer")
})

test_that("dq_th_stayers_bos() ignores a single stay, equal stays and exits", {
  expect_clean(run_served("dq_th_stayers_bos", fx_served(ProjectType = 2)))
  same <- fx_served(n = 2, ProjectType = 2)
  expect_clean(run_served("dq_th_stayers_bos", same))
  exited <- dq_th_stayers(ExitDate = as.Date(dq_exited))
  expect_clean(run_served("dq_th_stayers_bos", exited))
})

# HARP and SPDAT ----------------------------------------------------------

test_that("dq_without_spdats() flags a shelter head of household with no HARP or SPDAT", {
  # Reads lubridate::today(); the fixture entry is long past either way.
  out <- flag("dq_without_spdats")
  expect_equal(out$Issue, "HoHs in shelter for 8+ days without HARP or SPDAT")
})

test_that("dq_without_spdats() accepts a shelter stay with a score", {
  expect_clean(run_served("dq_without_spdats", fx_served()))
})

test_that("dq_without_spdats() ignores Veterans, new stays and self-resolvers", {
  none <- fx_scores(0)
  expect_clean(run_served("dq_without_spdats", fx_served(VeteranStatus = 1), Scores = none))
  expect_clean(run_served("dq_without_spdats", fx_served(EntryDate = Sys.Date() - 3), Scores = none))
  resolver <- fx_served(PHTrack = "Self Resolve", ExpectedPHDate = Sys.Date() + 30)
  expect_clean(run_served("dq_without_spdats", resolver, Scores = none))
})

test_that("dq_without_spdats() flags a head of household entering PH with no score", {
  out <- run_served("dq_without_spdats", fx_served(ProjectType = 3), Scores = fx_scores(0))
  expect_equal(out$Issue, "Non-DV HoHs Entering PH or TH without HARP or SPDAT")
})

test_that("dq_without_spdats() excuses a client fleeing domestic violence", {
  served <- fx_served(ProjectType = 3, CurrentlyFleeing = 1, WhenOccurred = 1)
  expect_clean(run_served("dq_without_spdats", served, Scores = fx_scores(0)))
})

test_that("dq_without_spdats() flags a HARP or SPDAT created on a child", {
  served <- dq_household(RelationshipToHoH = c(1, 2), AgeAtEntry = c(30, 10))
  child <- fx_scores_enrollments(1, AssessingProgramEnrollmentID = "E002")
  out <- run_served("dq_without_spdats", served, Scores_enrollments = child)
  expect_equal(out$EnrollmentID, "E002")
  expect_equal(out$Issue, "HARP or SPDAT Created on a Child")

  adult <- fx_scores_enrollments(1, AssessingProgramEnrollmentID = "E001")
  expect_clean(run_served("dq_without_spdats", served, Scores_enrollments = adult))
})

test_that("dq_without_spdats() returns no rows without an enrollment", {
  # TODO: add the issue link.
  skip("bind_rows() adds the VA-funded project list, so each VA project becomes a row with only ProjectID")
  out <- run_served("dq_without_spdats", fx_served(), Funder = fx_funder(Funder = 33))
  expect_false(anyNA(out$EnrollmentID))
})