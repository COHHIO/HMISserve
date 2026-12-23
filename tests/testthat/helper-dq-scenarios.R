# One flagging scenario per check (roadmap #22): a deps list that makes the
# check return at least one row. The harness and the family tests both use
# these. All values are invented.

# Deps with a hand-built served_in_date_range.
dq_with <- function(served, ...) {
  d <- fx_deps(...)
  d$served_in_date_range <- served
  d
}

# Two people in one household.
dq_household <- function(...) fx_served(n = 2, HouseholdID = "H001", ...)

# One person with two enrollments, E001 then E002.
dq_two_stays <- function(...) fx_served(n = 2, PersonalID = "P001", UniqueID = "U001", ...)

# Run any check on fixtures, supplying what data_quality() supplies implicitly.
dq_run_any <- function(fn, deps) {
  # Looker reads return an empty table with the columns the check asks for.
  testthat::local_mocked_bindings(
    hs_read = function(name, kind, col_types = NULL) {
      out <- tibble::as_tibble(fx_spec_protos(col_types))
      # The check selects ProjectID, so the Look must return it even though
      # col_types doesn't list it.
      if (name == "Future_Entry") out$ProjectID <- character()
      # A real Look returns only the columns in col_types; extras would
      # collide with the served table's columns in the join.
      if (!is.null(deps$looks[[name]])) {
        return(deps$looks[[name]][intersect(names(deps$looks[[name]]), names(out))])
      }
      out
    },
    .package = "HMISserve"
  )
  # Some checks read these as globals instead of arguments, as the pipeline
  # script happens to define them.
  globals <- c("Project")
  stopifnot(!any(vapply(globals, exists, TRUE, envir = globalenv(), inherits = FALSE)))
  list2env(deps[globals], envir = globalenv())
  withr::defer(rm(list = globals, envir = globalenv()))

  # Four future-date checks read guidance keys that R/guidance.R lacks, so
  # without these they drop the Guidance column and error (see
  # dq_missing_guidance in test-dq-harness.R).
  for (key in c("future_assessment", "future_harp", "future_homeless_start_date", "future_movein")) {
    deps$guidance[[key]] <- rlang::`%||%`(deps$guidance[[key]], key)
  }
  deps$data_types <- HMISprep::data_types
  # This guidance entry is R code that dq_overlaps() evaluates, so the
  # fixture's echo-the-key value won't do.
  deps$guidance$project_stays_eval <- '"project_stays_eval"'
  fx_run_check(fn, deps)
}

# Deps plus the rows a Looker file returns. `looks` is a named list of tibbles
# keyed by the name the check passes to hs_read().
dq_with_looks <- function(looks, deps = dq_with(fx_served())) {
  deps$looks <- looks
  deps
}

# One Looker row for a future-date check. Dates far from today keep the
# tests from depending on when they run.
dq_future <- as.Date("2099-01-01")
dq_past <- as.Date("2000-01-01")
dq_look <- function(...) {
  tibble::tibble(
    UniqueID = "U001", PersonalID = "P001", EnrollmentID = fx_served()$EnrollmentID,
    ProjectName = fx_served()$ProjectName, ProjectID = fx_served()$ProjectID, ...
  )
}

# Run a check's flagging scenario, or the check on a hand-built served table.
flag <- function(fn) dq_run_any(fn, dq_flags[[fn]]())
run_served <- function(fn, served, ...) dq_run_any(fn, dq_with(served, ...))

expect_clean <- function(out) {
  testthat::expect_equal(nrow(out), 0, label = paste(deparse(substitute(out)), "rows"))
}

# A person who exits on a known date.
dq_exited <- "2026-05-01"

# A Veteran with every veteran question answered "No" or a valid value.
dq_vet <- list(
  VeteranStatus = 1, YearEnteredService = 2000, YearSeparated = 2005,
  WorldWarII = 0, KoreanWar = 0, VietnamWar = 0, DesertStorm = 0,
  AfghanistanOEF = 0, IraqOIF = 0, IraqOND = 0, OtherTheater = 0,
  MilitaryBranch = 1, DischargeStatus = 1
)

# Deps for the SSVF checks: one SSVF enrollment, with the Client and
# Enrollment columns that ssvf_served_in_date_range() carries over.
dq_ssvf <- function(client = dq_vet, enrollment = list(PercentAMI = 1L, VAMCStation = "506"),
                    served = list()) {
  d <- fx_deps()
  d$served_in_date_range <- do.call(fx_served, c(list(GrantType = "SSVF"), served))
  d$ssvf_served_in_date_range <- ssvf_served_in_date_range(
    do.call(fx_enrollment, enrollment), d$served_in_date_range, do.call(fx_client, client)
  )
  d
}

# The default client with one IncomeBenefits row.
dq_income <- function(...) dq_with(fx_served(), IncomeBenefits = fx_income(...))

# Every health insurance source answered "No".
dq_no_insurance <- list(
  Medicaid = 0, Medicare = 0, SCHIP = 0, VHAServices = 0, EmployerProvided = 0,
  COBRA = 0, PrivatePay = 0, StateHealthIns = 0, IndianHealthServices = 0,
  OtherInsurance = 0
)

# A shelter stay (E002) that ends during, or on the move-in date of, the same
# person's stay in another project (E001).
dq_exit_during <- function(type, move_in = NA, exit = "2026-05-01", destination = 116, ...) {
  dq_two_stays(
    ProjectType = c(type, 0),
    EntryDate = as.Date(c("2026-01-01", "2026-04-01")),
    MoveInDateAdjust = as.Date(c(move_in, NA)),
    ExitDate = as.Date(c(NA, exit)),
    ExitAdjust = as.Date(c("2026-06-30", exit)),
    Destination = c(NA, destination),
    ...
  )
}

# A rapid rehousing enrollment with no move-in date.
dq_rrh_no_move_in <- function(item = "Rental Assistance", ...) {
  dq_with(fx_served(ProjectType = 13, ...),
          Services_enroll_extras = fx_services(ServiceItemName = item))
}

# Two people in a Transitional Housing program, one in much longer.
dq_th_stayers <- function(...) {
  fx_served(n = 2, ProjectType = 2, EntryDate = as.Date(c("2025-01-01", "2026-04-01")), ...)
}

# A PATH enrollment from before outreach_to_cls with one contact on `contact`.
dq_path_contact <- function(contact, entry = "2024-01-01") {
  entry <- as.Date(entry)
  dq_with(fx_served(GrantType = "PATH", EntryDate = entry, EntryAdjust = entry),
          Contacts = fx_contacts(ContactDate = as.Date(contact)))
}

dq_flags <- list(
  # (a) High Priority and household checks
  dq_hh_children_only = function() dq_with(fx_served(AgeAtEntry = 10)),
  dq_hh_no_hoh = function() dq_with(fx_served(RelationshipToHoH = 2)),
  dq_hh_missing_rel_to_hoh = function() dq_with(dq_household(RelationshipToHoH = c(1, 99))),
  dq_hh_active_client_no_hoh = function() {
    dq_with(dq_household(RelationshipToHoH = c(1, 2),
                         ExitDate = as.Date(c("2026-05-01", NA))))
  },
  dq_duplicate_ees = function() dq_with(dq_two_stays()),
  dq_missing_path_contact = function() {
    dq_with(fx_served(GrantType = "PATH"), Contacts = fx_contacts(0))
  },
  dq_overlaps = function() {
    # Two emergency shelter stays: 1 Jan to 1 Mar, and 1 Feb to 1 Apr.
    entry <- as.Date(c("2026-01-01", "2026-02-01"))
    exit <- as.Date(c("2026-03-01", "2026-04-01"))
    dq_with(dq_two_stays(ProjectType = 0, EntryDate = entry, EntryAdjust = entry,
                         ExitDate = exit, ExitAdjust = exit))
  },

  # (b) Missing-data and other Error checks
  dq_name = function() dq_with(fx_served(FirstName = "Missing")),
  dq_dob = function() dq_with(fx_served(DOB = NA)),
  dq_ssn = function() dq_with(fx_served(SSN = "Missing")),
  dq_race = function() dq_with(fx_served(RaceNone = 99)),
  dq_sex = function() dq_with(fx_served(Sex = 99)),
  dq_veteran = function() dq_with(fx_served(VeteranStatus = 99)),
  dq_missing_approx_date_homeless = function() dq_with(fx_served(DateToStreetESSH = NA)),
  dq_missing_previous_street_ESSH = function() dq_with(fx_served(LOSUnderThreshold = 1)),
  dq_missing_prior_living_situation = function() dq_with(fx_served(LivingSituation = 99)),
  dq_missing_months_times_homeless = function() {
    dq_with(fx_served(TimesHomelessPastThreeYears = 99))
  },
  dq_missing_living_situation = function() {
    dq_with(fx_served(ProjectType = 2, LivingSituation = 215, LengthOfStay = 2))
  },
  dq_detail_missing_disabilities = function() dq_with(fx_served(DisablingCondition = 99)),
  dq_missing_county_served = function() dq_with(fx_served(CountyServed = NA)),
  dq_missing_county_prior = function() dq_with(fx_served(CountyPrior = NA)),
  dq_missing_hi_entry = function() dq_income(InsuranceFromAnySource = 99),
  dq_missing_hi_exit = function() {
    dq_income(InsuranceFromAnySource = 99, DataCollectionStage = 3)
  },
  dq_missing_income = function() dq_income(IncomeFromAnySource = 99),
  dq_missing_ncbs = function() dq_income(BenefitsFromAnySource = 99),
  dq_conflicting_income = function() {
    dq_income(IncomeFromAnySource = 1, DataCollectionStage = 3)
  },
  dq_conflicting_hi_ee = function() {
    do.call(dq_income, c(list(InsuranceFromAnySource = 1), dq_no_insurance))
  },
  dq_conflicting_unlikely_ncbs = function() dq_income(BenefitsFromAnySource = 1),
  dq_psh_incorrect_destination = function() {
    dq_with(dq_exit_during(3, move_in = "2026-05-01"))
  },
  dq_th_check_exit_destination = function() dq_with(dq_exit_during(2)),
  dq_sh_check_exit_destination = function() dq_with(dq_exit_during(8)),
  dq_services_rent_paid_no_move_in = function() dq_rrh_no_move_in(),

  # (c) Warnings
  dq_check_disability_ssi = function() {
    dq_with(fx_served(DisablingCondition = 0), IncomeBenefits = fx_income(SSI = 1L))
  },
  dq_check_eligibility = function() {
    dq_with(fx_served(ProjectType = 3, LivingSituation = 205, LengthOfStay = 4))
  },
  dq_date_homeless_after_entry = function() {
    dq_with(fx_served(DateToStreetESSH = fx_entry(fx_as_of) + 30))
  },
  dq_dkr_LoS = function() dq_with(fx_served(LengthOfStay = 8)),
  dq_dkr_client_veteran_info = function() {
    dq_ssvf(client = utils::modifyList(dq_vet, list(WorldWarII = 9)))
  },
  dq_dkr_destination = function() {
    dq_with(fx_served(ExitDate = as.Date(dq_exited), Destination = 8))
  },
  dq_dkr_months_times_homeless = function() {
    dq_with(fx_served(MonthsHomelessPastThreeYears = 9))
  },
  dq_dkr_prior_living_situation = function() dq_with(fx_served(LivingSituation = 9)),
  dq_invalid_months_times_homeless = function() {
    dq_with(fx_served(MonthsHomelessPastThreeYears = 105))
  },
  dq_months_homeless_tbd = function() {
    dq_with(fx_served(MonthsHomelessPastThreeYears = 99))
  },
  dq_mahoning_ce_60_days = function() {
    dq_with(fx_served(), mahoning_projects = fx_mahoning_projects(1, ProjectTypeCode = "Coordinated Entry"))
  },
  dq_missing_destination = function() {
    dq_with(fx_served(ExitDate = as.Date(dq_exited), Destination = NA))
  },
  dq_psh_check_exit_destination = function() {
    dq_with(dq_exit_during(3, move_in = "2026-02-01"))
  },
  dq_rrh_check_exit_destination = function() {
    dq_with(dq_exit_during(13, move_in = dq_exited))
  },
  dq_psh_missing_project_stay = function() {
    dq_with(fx_served(ExitDate = as.Date(dq_exited), Destination = 3))
  },
  dq_rrh_missing_project_stay = function() {
    dq_with(fx_served(ExitDate = as.Date(dq_exited), Destination = 435, RentalSubsidyType = 431))
  },
  dq_sh_missing_project_stay = function() {
    dq_with(fx_served(ExitDate = as.Date(dq_exited), Destination = 118))
  },
  dq_th_missing_project_stay = function() {
    dq_with(fx_served(ExitDate = as.Date(dq_exited), Destination = 2))
  },
  dq_referrals_outstanding = function() {
    dq_with(fx_served(), Referrals = fx_referrals(1, R_ReferralDaysElapsed = 20, R_DaysInQueue = 20))
  },
  dq_services_on_non_hoh = function() dq_with(fx_served(RelationshipToHoH = 2)),
  dq_th_stayers_bos = function() dq_with(dq_th_stayers()),
  dq_without_spdats = function() dq_with(fx_served(), Scores = fx_scores(0)),

  # (c) PATH
  dq_SOAR_missing_at_exit = function() {
    dq_with(fx_served(GrantType = "PATH"), IncomeBenefits = fx_income(DataCollectionStage = 3))
  },
  dq_incorrect_path_contact_date = function() dq_path_contact(contact = "2024-02-01"),
  dq_path_enrolled_missing = function() {
    dq_with(fx_served(GrantType = "PATH", ExitDate = as.Date(dq_exited), ClientEnrolledInPATH = 99))
  },
  dq_path_missing_los_res_prior = function() {
    dq_with(fx_served(ClientEnrolledInPATH = 1, LengthOfStay = 99))
  },
  dq_path_no_status_at_exit = function() {
    dq_with(fx_served(GrantType = "PATH", ExitDate = as.Date(dq_exited), ClientEnrolledInPATH = 1))
  },
  dq_path_reason_missing = function() {
    dq_with(fx_served(GrantType = "PATH", ClientEnrolledInPATH = 0))
  },
  dq_path_status_determination = function() {
    dq_with(fx_served(GrantType = "PATH", ClientEnrolledInPATH = 1))
  },

  # (c) SSVF
  dq_referrals_on_hh_members_ssvf = function() {
    dq_with(fx_served(RelationshipToHoH = 2, GrantType = "SSVF"),
            Referrals = fx_referrals(1, R_ReferredProjectName = "Fixture SSVF"))
  },
  dq_services_on_hh_members_ssvf = function() {
    dq_with(fx_served(RelationshipToHoH = 2, GrantType = "SSVF"))
  },
  dq_ssvf_missing_percent_ami = function() {
    dq_ssvf(enrollment = list(PercentAMI = NA_integer_))
  },
  dq_ssvf_missing_vamc_station = function() {
    dq_ssvf(enrollment = list(VAMCStation = NA_character_))
  },
  dq_veteran_missing_branch = function() {
    dq_ssvf(utils::modifyList(dq_vet, list(MilitaryBranch = NA)))
  },
  dq_veteran_missing_discharge_status = function() {
    dq_ssvf(utils::modifyList(dq_vet, list(DischargeStatus = NA)))
  },
  dq_veteran_missing_year_entered = function() {
    dq_ssvf(utils::modifyList(dq_vet, list(YearEnteredService = NA)))
  },
  dq_veteran_missing_wars = function() {
    dq_ssvf(utils::modifyList(dq_vet, list(WorldWarII = NA)))
  },
  dq_veteran_missing_year_separated = function() {
    dq_ssvf(utils::modifyList(dq_vet, list(YearSeparated = NA)))
  },

  # (d) Future-date checks
  dq_future_assessment_date = function() {
    dq_with_looks(list(Future_Assessments = dq_look(AssessmentDate = dq_future)))
  },
  dq_future_entry_date = function() {
    dq_with_looks(list(Future_Entry = dq_look(EntryDate = dq_future, CreatedDate = dq_past)))
  },
  dq_future_exit_date = function() {
    dq_with_looks(list(Future_Exits = dq_look(ExitDate = dq_future)))
  },
  dq_future_harp_date = function() {
    dq_with_looks(list(Future_HARP = dq_look(AssessmentDate = dq_future, AddedDate = dq_past)))
  },
  dq_future_homeless_start_date = function() {
    dq_with_looks(list(Future_ApproxHomelessDate = dq_look(
      ApproximateDateHomeless = dq_future, AddedDate = dq_past
    )))
  },
  dq_future_move_in_date = function() {
    dq_with_looks(list(Future_MoveInDate = dq_look(
      MoveInDate = dq_future, CreatedDate = dq_past, EntryDate = dq_past
    )))
  }
)