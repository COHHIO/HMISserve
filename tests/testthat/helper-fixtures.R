# Synthetic HMIS fixtures (roadmap #20).
#
# Every value in this file is invented. No fixture may be built from a real
# export. IDs follow a fixed pattern (P001, E001, ...) so they can't be
# mistaken for Clarity IDs, and FirstName/SSN only ever hold HMISprep's
# categories ("ok", "Missing", ...), never names or numbers.
#
# Builders take `n` (rows) and `...` (column overrides). An override must name
# an existing column and be length 1 or n. NA is cast to the column's type,
# and dates can be given as "YYYY-MM-DD" strings.
#
#   fx_served(DOB = NA, DOBDataQuality = 1)        # one client, missing DOB
#   fx_served(n = 2, ProjectType = 13, MoveInDate = NA)
#   fx_deps(IncomeBenefits = fx_income(IncomeFromAnySource = 99))
#
# Row i of every person-level builder is the same person and enrollment
# (P00i / U00i / E00i / H00i), so fx_client(n = 2) and fx_enrollment(n = 2)
# join without any setup.
#
# Column types come from HMISdata::hmis_csv_specs and HMISdata::look_specs.
# Columns that only exist after HMISprep are typed in fx_derived_types. A
# column with no type in either place is an error, so upstream renames show
# up as a failing test instead of a silently untyped column.

fx_as_of <- as.Date("2026-06-30")

# Internal helpers --------------------------------------------------------

# One zero-length prototype vector per column of a readr::cols() spec.
fx_spec_protos <- function(spec) {
  lapply(spec$cols, function(col) {
    switch(class(col)[1],
      collector_character = character(),
      collector_integer = integer(),
      collector_double = double(),
      collector_number = double(),
      collector_logical = logical(),
      collector_date = as.Date(character()),
      collector_datetime = as.POSIXct(character(), tz = "UTC"),
      character()
    )
  })
}

# Look up specs by name. "Client" means the HUD CSV spec; prefix "look:" for
# a Looker spec, e.g. "look:Contact".
fx_specs <- function(tables) {
  lapply(tables, function(t) {
    if (startsWith(t, "look:")) {
      HMISdata::look_specs[[sub("^look:", "", t)]]
    } else {
      HMISdata::hmis_csv_specs[[t]]
    }
  })
}

# Columns that only exist after HMISprep / pe_add_* joins, with their types.
# FirstName and SSN are typed here on purpose: by the time the DQ checks see
# them, HMISprep has replaced the raw values with categories.
fx_derived_types <- list(
  FirstName = character(),
  SSN = character(),
  AgeAtEntry = integer(),
  EntryAdjust = as.Date(character()),
  ExitAdjust = as.Date(character()),
  MoveInDateAdjust = as.Date(character()),
  UniqueID = character(),
  UserCreating = character(),
  FundingSourceCode = integer(),
  NonFederalFundingSourceCode = integer(),
  CountyServed = character(),
  CountyPrior = character(),
  PHTrack = character(),
  ExpectedPHDate = as.Date(character()),
  ProjectName = character(),
  ProjectType = integer(),
  ProjectTypeCode = character(),
  GrantType = character(),
  OrganizationName = character(),
  ProjectCounty = character(),
  ProjectRegion = integer(),
  HPScreeningScore = integer(),
  ThresholdScore = integer(),
  VAMCStation = character(),
  PercentAMI = integer()
)

# Pool of prototypes: derived types first, then each spec in order (first
# one wins when two specs share a column, e.g. DateCreated).
fx_type_pool <- function(tables) {
  Reduce(function(acc, spec) {
    p <- fx_spec_protos(spec)
    c(acc, p[setdiff(names(p), names(acc))])
  }, fx_specs(tables), init = fx_derived_types)
}

# Prototypes for exactly `cols`, erroring on any column with no known type.
fx_protos <- function(cols, tables) {
  pool <- fx_type_pool(tables)
  unknown <- setdiff(cols, names(pool))
  if (length(unknown) > 0) {
    stop("No type for fixture column(s): ", paste(unknown, collapse = ", "),
         ". Add them to fx_derived_types or check the HMISdata specs.",
         call. = FALSE)
  }
  pool[cols]
}

# Cast one value to a prototype.
fx_cast <- function(x, proto, col) {
  if (inherits(proto, "Date") && is.character(x)) x <- as.Date(x)
  if (inherits(proto, "POSIXct") && is.character(x)) x <- as.Date(x)
  if (inherits(proto, "POSIXct") && inherits(x, "Date")) {
    x <- as.POSIXct(x, tz = "UTC")
  }
  tryCatch(
    vctrs::vec_cast(x, proto),
    error = function(e) {
      stop("Can't use the value given for `", col, "`: ",
           conditionMessage(e), call. = FALSE)
    }
  )
}

# Build an n-row tibble from defaults, applying overrides and casting every
# column to its prototype type. Column order follows `defaults`.
fx_build <- function(n, defaults, overrides, protos) {
  if (length(overrides) > 0 && (is.null(names(overrides)) ||
                                any(names(overrides) == ""))) {
    stop("Fixture overrides must be named.", call. = FALSE)
  }
  bad <- setdiff(names(overrides), names(defaults))
  if (length(bad) > 0) {
    stop("Unknown fixture column(s): ", paste(bad, collapse = ", "),
         call. = FALSE)
  }
  vals <- utils::modifyList(defaults, overrides, keep.null = TRUE)
  out <- lapply(names(vals), function(col) {
    v <- vals[[col]]
    if (!length(v) %in% c(1L, n)) {
      stop("`", col, "` has length ", length(v), "; expected 1 or ", n, ".",
           call. = FALSE)
    }
    rep_len(fx_cast(v, protos[[col]], col), n)
  })
  tibble::as_tibble(rlang::set_names(out, names(vals)))
}

# Build a table with every column of `tables` (NA unless given in
# `defaults`), plus any extra columns named in `defaults`. `drop` removes
# spec columns the real table doesn't carry.
fx_table <- function(n, tables, defaults, overrides, drop = character()) {
  spec_cols <- setdiff(unique(unlist(lapply(fx_specs(tables), function(s) names(s$cols)))), drop)
  cols <- union(spec_cols, names(defaults))
  full <- rlang::set_names(rep(list(NA), length(cols)), cols)
  full[names(defaults)] <- defaults
  fx_build(n, full, overrides, fx_protos(cols, tables))
}

fx_ids <- function(prefix, n) sprintf("%s%03d", prefix, seq_len(n))

fx_entry <- function(as_of) as.Date(as_of) - 90

# Person- and enrollment-level defaults shared by fx_served() and
# fx_enrollment(), so the raw table and the served table describe the same
# clean record.
fx_person_defaults <- function(n, as_of) {
  entry <- fx_entry(as_of)
  list(
    # IDs
    PersonalID = fx_ids("P", n),
    UniqueID = fx_ids("U", n),
    EnrollmentID = fx_ids("E", n),
    HouseholdID = fx_ids("H", n),
    ProjectID = "PRJ001",
    UserCreating = "fx_user",

    # Client (post-HMISprep categories for FirstName and SSN)
    FirstName = "ok",
    NameDataQuality = 1L,
    SSN = "ok",
    SSNDataQuality = 1L,
    DOB = as.Date("1990-01-15"),
    DOBDataQuality = 1L,
    AgeAtEntry = 36L,
    AmIndAKNative = 0L,
    Asian = 0L,
    BlackAfAmerican = 0L,
    HispanicLatinao = 0L,
    MidEastNAfrican = 0L,
    NativeHIPacific = 0L,
    White = 1L,
    RaceNone = NA,
    AdditionalRaceEthnicity = NA,
    Sex = 0L,
    VeteranStatus = 0L,

    # Enrollment: adult head of household, unsheltered before entry
    EntryDate = entry,
    EntryAdjust = entry,
    RelationshipToHoH = 1L,
    DisablingCondition = 0L,
    LivingSituation = 116L,
    LengthOfStay = 4L,
    LOSUnderThreshold = NA,
    PreviousStreetESSH = NA,
    DateToStreetESSH = lubridate::floor_date(entry, "month"),
    TimesHomelessPastThreeYears = 1L,
    MonthsHomelessPastThreeYears = 101L,
    MoveInDate = NA,
    MoveInDateAdjust = NA,
    CountyServed = "Defiance",
    CountyPrior = "Defiance",
    RentalSubsidyType = NA,
    DateCreated = entry,
    DateDeleted = NA,

    # PATH / SSVF
    ClientEnrolledInPATH = NA,
    DateOfPATHStatus = NA,
    DateOfEngagement = NA,
    ReasonNotEnrolled = NA,
    PHTrack = NA,
    ExpectedPHDate = NA,
    FundingSourceCode = NA,
    NonFederalFundingSourceCode = NA,

    # Exit: still enrolled
    ExitDate = NA,
    ExitAdjust = as.Date(as_of),
    Destination = NA,
    DestinationSubsidyType = NA
  )
}

# Project-level defaults shared by fx_served() and fx_project().
fx_project_defaults <- function() {
  list(
    ProjectID = "PRJ001",
    OrganizationID = "ORG001",
    OrganizationName = "Fixture Org",
    ProjectName = "Fixture Shelter",
    ProjectType = 0L,
    GrantType = NA,
    OperatingStartDate = as.Date("2015-01-01"),
    OperatingEndDate = NA,
    ProjectCounty = "Defiance",
    ProjectRegion = 1L
  )
}

# Builders: settings and lookups ------------------------------------------

#' Reporting-period dates
#'
#' Mirrors the structure HMISprep::load_dates() returns, computed from
#' `as_of` instead of Sys.Date(). Only the fields the DQ code reads are
#' filled.
fx_rm_dates <- function(as_of = fx_as_of) {
  as_of <- as.Date(as_of)
  first <- lubridate::floor_date(as_of, "year")
  data_goes_back_to <- first - lubridate::years(2)
  check_dq_back_to <- lubridate::make_date(lubridate::year(data_goes_back_to), 10, 1)
  this_month <- lubridate::floor_date(as_of, "month")
  two_yrs_prior_end <- this_month - 1
  two_yrs_prior_start <- lubridate::`%m-%`(this_month, lubridate::period(24, "months"))

  list(
    hc = list(
      data_goes_back_to = data_goes_back_to,
      unsheltered_data_start = data_goes_back_to,
      check_dq_back_to = check_dq_back_to,
      outreach_to_cls = check_dq_back_to,
      check_eligibility_back_to = check_dq_back_to - lubridate::years(3),
      psh_started_collecting_move_in_date = as.Date("2017-10-01"),
      began_requiring_spdats = as.Date("2019-01-01"),
      prior_living_situation_required = as.Date("2016-10-01"),
      no_more_svcs_on_hh_members = as.Date("2019-02-01")
    ),
    meta_HUDCSV = list(
      Export_Date = as_of,
      Export_Start = data_goes_back_to,
      Export_End = as_of
    ),
    calc = list(
      data_goes_back_to = data_goes_back_to,
      two_yrs_prior_start = two_yrs_prior_start,
      two_yrs_prior_end = two_yrs_prior_end,
      two_yrs_prior_range = lubridate::interval(two_yrs_prior_start, two_yrs_prior_end)
    )
  )
}

#' Guidance stub
#'
#' Same keys as the package's `guidance` list, but each value is its own key,
#' so tests can assert `Guidance == "missing_pii"` instead of matching
#' paragraphs. Keys stay in sync with R/guidance.R automatically.
fx_guidance <- function() {
  as.list(rlang::set_names(names(guidance)))
}

# Builders: the served table ----------------------------------------------

#' Clients served in the reporting period
#'
#' One row per enrollment, in the shape `served_in_date_range()` returns.
#' This is what nearly every dq_* check takes as its first argument, so most
#' per-check tests should start here rather than with fx_deps().
#'
#' Defaults describe a clean record: an adult head of household in an
#' emergency shelter, entered 90 days before `as_of`, still enrolled, with
#' every universal data element answered. Program-specific fields (PATH,
#' SSVF, exits) default to NA.
fx_served <- function(n = 1, ..., as_of = fx_as_of) {
  defaults <- c(
    fx_person_defaults(n, as_of),
    fx_project_defaults()[setdiff(names(fx_project_defaults()), "ProjectID")],
    list(DomesticViolenceSurvivor = 0L, WhenOccurred = NA, CurrentlyFleeing = NA)
  )
  protos <- fx_protos(
    names(defaults),
    c("Enrollment", "Client", "Exit", "Project", "HealthAndDV")
  )
  fx_build(n, defaults, list(...), protos)
}

# Builders: raw tables ----------------------------------------------------

#' Client (as HMISprep leaves it)
#'
#' HUD Client columns plus UniqueID. LastName, MiddleName and NameSuffix are
#' dropped, and FirstName/SSN hold categories, as in Client.parquet.
fx_client <- function(n = 1, ..., as_of = fx_as_of) {
  p <- fx_person_defaults(n, as_of)
  keep <- intersect(names(p), c(names(HMISdata::hmis_csv_specs$Client$cols), "UniqueID"))
  defaults <- c(p[keep], list(DateCreated = fx_entry(as_of) - 1))
  fx_table(n, "Client", defaults, list(...),
           drop = c("LastName", "MiddleName", "NameSuffix"))
}

#' Enrollment_extra_Client_Exit_HH_CL_AaE
#'
#' The wide enrollment table: every HUD Enrollment, Exit and Client column
#' plus the columns HMISprep adds (adjusted dates, AgeAtEntry, UniqueID,
#' project name and type, SSVF fields). Spec columns the defaults don't set
#' are NA.
fx_enrollment <- function(n = 1, ..., as_of = fx_as_of) {
  p <- fx_project_defaults()
  defaults <- c(
    fx_person_defaults(n, as_of),
    list(
      ProjectName = p$ProjectName,
      ProjectType = p$ProjectType,
      HPScreeningScore = NA,
      ThresholdScore = NA,
      VAMCStation = NA,
      PercentAMI = NA
    )
  )
  fx_table(n, c("Enrollment", "Exit", "Client"), defaults, list(...),
           drop = c("LastName", "MiddleName", "NameSuffix"))
}

#' Project (with the extras projects_current_hmis() needs)
#'
#' HUD Project columns plus HMISParticipationType and the pe_add_* columns
#' (GrantType, OrganizationName, ProjectCounty, ProjectRegion).
fx_project <- function(n = 1, ...) {
  defaults <- c(
    fx_project_defaults(),
    list(
      ProjectID = fx_ids("PRJ", n),
      ContinuumProject = 1L,
      HMISParticipationType = 1L
    )
  )
  protos <- fx_protos(
    union(names(HMISdata::hmis_csv_specs$Project$cols), names(defaults)),
    c("Project", "HMISParticipation")
  )
  cols <- names(protos)
  full <- rlang::set_names(rep(list(NA), length(cols)), cols)
  full[names(defaults)] <- defaults
  fx_build(n, full, list(...), protos)
}

#' Inventory
fx_inventory <- function(n = 1, ...) {
  defaults <- list(
    InventoryID = fx_ids("INV", n),
    ProjectID = "PRJ001",
    CoCCode = "OH-507",
    HouseholdType = 1L,
    Availability = 1L,
    UnitInventory = 10L,
    BedInventory = 10L,
    ESBedType = 1L,
    InventoryStartDate = as.Date("2015-01-01"),
    InventoryEndDate = NA
  )
  fx_table(n, "Inventory", defaults, list(...))
}

#' IncomeBenefits at entry
#'
#' Defaults answer "no" to income, benefits and health insurance. To test
#' a "yes", set the FromAnySource column and at least one source column.
fx_income <- function(n = 1, ..., as_of = fx_as_of) {
  defaults <- list(
    IncomeBenefitsID = fx_ids("IB", n),
    EnrollmentID = fx_ids("E", n),
    PersonalID = fx_ids("P", n),
    InformationDate = fx_entry(as_of),
    IncomeFromAnySource = 0L,
    BenefitsFromAnySource = 0L,
    InsuranceFromAnySource = 0L,
    DataCollectionStage = 1L
  )
  fx_table(n, "IncomeBenefits", defaults, list(...))
}

#' HealthAndDV at entry
fx_health_dv <- function(n = 1, ..., as_of = fx_as_of) {
  defaults <- list(
    HealthAndDVID = fx_ids("HDV", n),
    EnrollmentID = fx_ids("E", n),
    PersonalID = fx_ids("P", n),
    InformationDate = fx_entry(as_of),
    DomesticViolenceSurvivor = 0L,
    DataCollectionStage = 1L
  )
  fx_table(n, "HealthAndDV", defaults, list(...))
}

#' Disabilities at entry (one "No" response per row)
fx_disabilities <- function(n = 1, ..., as_of = fx_as_of) {
  defaults <- list(
    DisabilitiesID = fx_ids("D", n),
    EnrollmentID = fx_ids("E", n),
    PersonalID = fx_ids("P", n),
    InformationDate = fx_entry(as_of),
    DisabilityType = 5L,
    DisabilityResponse = 0L,
    DataCollectionStage = 1L
  )
  fx_table(n, "Disabilities", defaults, list(...))
}

#' Funder (defaults to a non-VA source, HUD ESG)
fx_funder <- function(n = 1, ...) {
  defaults <- list(
    FunderID = fx_ids("F", n),
    ProjectID = "PRJ001",
    Funder = 8L,
    GrantID = "FX-GRANT",
    StartDate = as.Date("2015-01-01"),
    EndDate = NA
  )
  fx_table(n, "Funder", defaults, list(...))
}

#' Scores (Looker Client_SPDAT, as HMISprep leaves it)
#'
#' One score per person, dated 10 days before entry, so the default record
#' counts as assessed.
fx_scores <- function(n = 1, ..., as_of = fx_as_of) {
  defaults <- list(
    UniqueID = fx_ids("U", n),
    PersonalID = fx_ids("P", n),
    ScoreDate = fx_entry(as_of) - 10,
    Score = 5L,
    Deleted = "No",
    Name = "Fixture Assessment"
  )
  fx_table(n, "look:Client_SPDAT", defaults, list(...), drop = "CustomScore")
}

#' Scores_enrollments (Looker Client_Scores_DQ_Enrollment)
fx_scores_enrollments <- function(n = 1, ..., as_of = fx_as_of) {
  defaults <- list(
    UniqueID = fx_ids("U", n),
    PersonalID = fx_ids("P", n),
    ScoreDate = fx_entry(as_of) - 10,
    Score = 5L,
    Deleted = "No",
    Name = "Fixture Assessment",
    AssessmentID = fx_ids("A", n),
    AssessingProgram = "Fixture Shelter",
    AssessingProgramEnrollmentID = fx_ids("E", n)
  )
  fx_table(n, "look:Client_Scores_DQ_Enrollment", defaults, list(...))
}

#' Contacts (Looker Contact), one contact on the entry date
fx_contacts <- function(n = 1, ..., as_of = fx_as_of) {
  defaults <- list(
    UniqueID = fx_ids("U", n),
    PersonalID = fx_ids("P", n),
    EnrollmentID = fx_ids("E", n),
    ContactDate = fx_entry(as_of),
    ProgramName = "Fixture Shelter"
  )
  fx_table(n, "look:Contact", defaults, list(...))
}

#' Referrals (Looker CE_Referrals_new with HMISprep's R_ prefix)
#'
#' Defaults to zero rows: a clean record has no open referrals. Pass n = 1
#' and the R_ columns you need for a referral scenario.
fx_referrals <- function(n = 0, ...) {
  spec <- HMISdata::look_specs$CE_Referrals_new$cols
  prefixed <- ifelse(names(spec) %in% c("PersonalID", "UniqueID"),
                     names(spec), paste0("R_", names(spec)))
  prefixed[prefixed == "R_Coordinated Entry Event Referral Result"] <- "R_ReferralResult"
  protos <- rlang::set_names(fx_spec_protos(HMISdata::look_specs$CE_Referrals_new),
                             prefixed)
  defaults <- rlang::set_names(rep(list(NA), length(prefixed)), prefixed)
  defaults$PersonalID <- fx_ids("P", n)
  defaults$UniqueID <- fx_ids("U", n)
  fx_build(n, defaults, list(...), protos)
}

#' Services_enroll_extras
#'
#' Defaults to one case-management service on the head of household. Use
#' ServiceItemName = "Rental Assistance" (or "Security...", "Utility...")
#' for the rent-paid checks.
fx_services <- function(n = 1, ..., as_of = fx_as_of) {
  defaults <- list(
    UniqueID = fx_ids("U", n),
    PersonalID = fx_ids("P", n),
    ServiceID = fx_ids("S", n),
    EnrollmentID = fx_ids("E", n),
    ProjectName = "Fixture Shelter",
    HouseholdID = fx_ids("H", n),
    ServiceStartDate = fx_entry(as_of) + 7,
    ServiceEndDate = fx_entry(as_of) + 7,
    RecordType = 200L,
    ServiceItemName = "Case Management",
    FundName = "Fixture Fund",
    FundingSourceID = "FS001",
    ServiceAmount = NA_real_
  )
  protos <- list(
    UniqueID = character(), PersonalID = character(), ServiceID = character(),
    EnrollmentID = character(), ProjectName = character(),
    HouseholdID = character(), ServiceStartDate = as.Date(character()),
    ServiceEndDate = as.Date(character()), RecordType = integer(),
    ServiceItemName = character(), FundName = character(),
    FundingSourceID = character(), ServiceAmount = double()
  )
  fx_build(n, defaults, list(...), protos)
}

#' mahoning_projects (zero rows by default: the fixture project is BoS)
fx_mahoning_projects <- function(n = 0, ...) {
  defaults <- list(
    ProjectID = fx_ids("PRJ", n),
    ProjectTypeCode = "Emergency Shelter - Entry Exit",
    ProjectName = "Fixture Mahoning Project"
  )
  protos <- list(ProjectID = character(), ProjectTypeCode = character(),
                 ProjectName = character())
  fx_build(n, defaults, list(...), protos)
}

# Builders: everything at once --------------------------------------------

#' Checks fx_deps() can feed directly.
#'
#' Every dq_* function in the package except:
#' - the dq_future_* checks, which read Looker files through hs_read()
#'   (they need local_mocked_bindings(), see #22);
#' - dq_overlaps and dq_check_eligibility, which data_quality() calls
#'   separately, outside the check_fns loop;
#' - dq_without_spdats, which reads `Scores_enrollments` without taking it as
#'   an argument (see the note in the #20 PR).
fx_check_fns <- function() {
  ns <- asNamespace("HMISserve")
  all <- grep("^dq_", ls(ns, all.names = TRUE), value = TRUE)
  skip <- c(grep("^dq_future_", all, value = TRUE),
            "dq_overlaps", "dq_check_eligibility")
  setdiff(all, skip)
}

#' Every dependency data_quality() and the DQ checks take
#'
#' A named list of consistent tables describing the same clean record(s).
#' Replace any table by name:
#'
#'   fx_deps(IncomeBenefits = fx_income(IncomeFromAnySource = 99))
#'
#' Tables that no check reads (Users, living_situation, assessments) are
#' typed but empty; data_quality() only checks that they exist.
fx_deps <- function(..., as_of = fx_as_of) {
  deps <- list(
    Client = fx_client(as_of = as_of),
    Enrollment_extra_Client_Exit_HH_CL_AaE = fx_enrollment(as_of = as_of),
    Project = fx_project(),
    Inventory = fx_inventory(),
    IncomeBenefits = fx_income(as_of = as_of),
    HealthAndDV = fx_health_dv(as_of = as_of),
    Disabilities = fx_disabilities(as_of = as_of),
    Funder = fx_funder(),
    Scores = fx_scores(as_of = as_of),
    Scores_enrollments = fx_scores_enrollments(as_of = as_of),
    Contacts = fx_contacts(as_of = as_of),
    Referrals = fx_referrals(),
    Referrals_full = fx_referrals(),
    Services_enroll_extras = fx_services(as_of = as_of),
    mahoning_projects = fx_mahoning_projects(),
    assessments = fx_table(0, "Assessment", list(), list()),
    Users = tibble::tibble(UserID = character(), UserName = character()),
    living_situation = tibble::tibble(Value = integer(), Text = character()),
    rm_dates = fx_rm_dates(as_of),
    guidance = fx_guidance(),
    vars = make_vars(),
    check_fns = fx_check_fns()
  )

  overrides <- list(...)
  bad <- setdiff(names(overrides), names(deps))
  if (length(bad) > 0) {
    stop("Unknown dependency: ", paste(bad, collapse = ", "), call. = FALSE)
  }
  deps[names(overrides)] <- overrides
  deps
}

#' Run the derived steps data_quality() runs before the checks.
#'
#' Returns fx_deps() plus projects_current_hmis, served_in_date_range and
#' ssvf_served_in_date_range, computed by the package's own functions.
fx_deps_served <- function(deps = fx_deps()) {
  deps$projects_current_hmis <- projects_current_hmis(
    Project = deps$Project, Inventory = deps$Inventory, rm_dates = deps$rm_dates
  )
  deps$served_in_date_range <- served_in_date_range(
    projects_current_hmis = deps$projects_current_hmis,
    Enrollment_extra_Client_Exit_HH_CL_AaE = deps$Enrollment_extra_Client_Exit_HH_CL_AaE,
    Client = deps$Client, Project = deps$Project, Inventory = deps$Inventory,
    HealthAndDV = deps$HealthAndDV, vars = deps$vars, rm_dates = deps$rm_dates
  )
  deps$ssvf_served_in_date_range <- ssvf_served_in_date_range(
    Enrollment_extra_Client_Exit_HH_CL_AaE = deps$Enrollment_extra_Client_Exit_HH_CL_AaE,
    served_in_date_range = deps$served_in_date_range,
    Client = deps$Client
  )
  deps
}

#' Call one check with its arguments pulled from a deps list by name.
fx_run_check <- function(fn_name, deps) {
  fn <- get(fn_name, envir = asNamespace("HMISserve"))
  fmls <- rlang::fn_fmls(fn)
  args <- names(fmls)[!vapply(fmls, is.logical, logical(1))]
  do.call(fn, deps[args])
}