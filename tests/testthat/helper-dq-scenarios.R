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
      out
    },
    .package = "HMISserve"
  )
  # Some checks read these as globals instead of arguments, as the pipeline
  # script happens to define them.
  globals <- c("Project", "Scores_enrollments")
  stopifnot(!any(vapply(globals, exists, TRUE, envir = globalenv(), inherits = FALSE)))
  list2env(deps[globals], envir = globalenv())
  withr::defer(rm(list = globals, envir = globalenv()))

  deps$data_types <- HMISprep::data_types
  # This guidance entry is R code that dq_overlaps() evaluates, so the
  # fixture's echo-the-key value won't do.
  deps$guidance$project_stays_eval <- '"project_stays_eval"'
  fx_run_check(fn, deps)
}

# Run a check's flagging scenario, or the check on a hand-built served table.
flag <- function(fn) dq_run_any(fn, dq_flags[[fn]]())
run_served <- function(fn, served, ...) dq_run_any(fn, dq_with(served, ...))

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
dq_exit_during <- function(type, move_in = NA, exit = "2026-05-01", destination = 116) {
  dq_two_stays(
    ProjectType = c(type, 0),
    EntryDate = as.Date(c("2026-01-01", "2026-04-01")),
    MoveInDateAdjust = as.Date(c(move_in, NA)),
    ExitDate = as.Date(c(NA, exit)),
    ExitAdjust = as.Date(c("2026-06-30", exit)),
    Destination = c(NA, destination)
  )
}

# A rapid rehousing enrollment with no move-in date.
dq_rrh_no_move_in <- function(item = "Rental Assistance", ...) {
  dq_with(fx_served(ProjectType = 13, ...),
          Services_enroll_extras = fx_services(ServiceItemName = item))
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
  dq_services_rent_paid_no_move_in = function() dq_rrh_no_move_in()
)