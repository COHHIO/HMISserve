# Synthetic fixtures (roadmap #20): the builders themselves, that they stay
# in sync with the package code, and that the clean defaults really are clean.

# fx_rm_dates -------------------------------------------------------------

test_that("fx_rm_dates() matches load_dates() logic for the default as-of", {
  d <- fx_rm_dates()

  expect_equal(d$meta_HUDCSV$Export_End, as.Date("2026-06-30"))
  expect_equal(d$hc$data_goes_back_to, as.Date("2024-01-01"))
  expect_equal(d$hc$check_dq_back_to, as.Date("2024-10-01"))
  expect_equal(d$hc$check_eligibility_back_to, as.Date("2021-10-01"))
  expect_equal(d$calc$data_goes_back_to, d$hc$data_goes_back_to)
})

test_that("fx_rm_dates() has every rm_dates field the DQ code reads", {
  d <- fx_rm_dates()
  used <- c(
    "calc$data_goes_back_to", "meta_HUDCSV$Export_End",
    "hc$began_requiring_spdats", "hc$check_dq_back_to",
    "hc$check_eligibility_back_to", "hc$no_more_svcs_on_hh_members",
    "hc$outreach_to_cls", "hc$prior_living_situation_required"
  )
  for (path in used) {
    parts <- strsplit(path, "$", fixed = TRUE)[[1]]
    expect_s3_class(d[[parts[1]]][[parts[2]]], "Date")
  }
})

# fx_guidance -------------------------------------------------------------

test_that("fx_guidance() has the package's keys and echoes them as values", {
  g <- fx_guidance()
  expect_setequal(names(g), names(guidance))
  expect_equal(g$missing_pii, "missing_pii")
})

# fx_served ---------------------------------------------------------------

test_that("fx_served() returns n rows with distinct IDs", {
  x <- fx_served(n = 3)
  expect_equal(nrow(x), 3)
  expect_equal(anyDuplicated(x$PersonalID), 0)
  expect_equal(anyDuplicated(x$EnrollmentID), 0)
})

test_that("fx_served() takes its types from the HMIS CSV specs", {
  x <- fx_served()
  expect_s3_class(x$DOB, "Date")
  expect_type(x$ProjectType, "integer")
  expect_type(x$PersonalID, "character")
  expect_s3_class(x$DateCreated, "POSIXct")
})

test_that("overrides replace defaults and NA keeps the column type", {
  x <- fx_served(n = 2, ProjectType = 13, MoveInDate = NA, DOB = "1985-03-01")
  expect_equal(x$ProjectType, c(13L, 13L))
  expect_type(x$ProjectType, "integer")
  expect_s3_class(x$MoveInDate, "Date")
  expect_equal(x$DOB[1], as.Date("1985-03-01"))

  y <- fx_served(n = 2, DOB = NA)
  expect_s3_class(y$DOB, "Date")
  expect_true(all(is.na(y$DOB)))
})

test_that("overrides can vary by row", {
  x <- fx_served(n = 2, RelationshipToHoH = c(1, 2))
  expect_equal(x$RelationshipToHoH, c(1L, 2L))
})

test_that("bad overrides fail loudly", {
  expect_error(fx_served(DOBB = NA), "Unknown fixture column")
  expect_error(fx_served(n = 3, Sex = c(0, 1)), "expected 1 or 3")
  expect_error(fx_served(ProjectType = "shelter"), "ProjectType")
})

test_that("fx_served() has every column served_in_date_range() selects", {
  # Pull the column names out of the function body so this test follows the
  # function when columns are added or removed.
  strings <- function(x) {
    if (is.character(x)) return(x)
    if (is.call(x) || is.pairlist(x) || is.expression(x)) {
      return(unlist(lapply(as.list(x), strings)))
    }
    character()
  }
  cols <- unique(grep("^[A-Za-z]+$", strings(body(served_in_date_range)),
                      value = TRUE))

  expect_gt(length(cols), 40)
  expect_true(all(cols %in% names(fx_served())),
              info = paste(setdiff(cols, names(fx_served())), collapse = ", "))
  expect_true(all(make_vars()$prep %in% names(fx_served())))
})

# One check end to end ----------------------------------------------------

test_that("dq_dob() finds nothing on a clean record", {
  out <- dq_dob(fx_served(), fx_guidance(), make_vars())
  expect_equal(nrow(out), 0)
})

test_that("dq_dob() flags each DOB problem", {
  served <- dplyr::bind_rows(
    fx_served(PersonalID = "P001", EnrollmentID = "E001", DOB = NA, DOBDataQuality = 1),
    fx_served(PersonalID = "P002", EnrollmentID = "E002", DOBDataQuality = 99),
    fx_served(PersonalID = "P003", EnrollmentID = "E003", DOBDataQuality = 8),
    fx_served(PersonalID = "P004", EnrollmentID = "E004", AgeAtEntry = -1)
  )

  out <- dq_dob(served, fx_guidance(), make_vars())

  expect_equal(out$PersonalID, c("P001", "P002", "P003", "P004"))
  expect_equal(out$Issue, c(
    "Missing DOB",
    "Missing Date of Birth Data Quality",
    "Don't Know/Prefers Not to Answer Approx. Date of Birth",
    "Incorrect Date of Birth or Entry Date"
  ))
  expect_equal(out$Type, c("Error", "Error", "Warning", "Error"))
  expect_equal(out$Guidance[1:3], c("missing_at_entry", "missing_at_entry", "dkr_data"))
  expect_named(out, make_vars()$we_want)
})

# Raw-table builders ------------------------------------------------------

test_that("raw builders share IDs row by row", {
  cl <- fx_client(n = 2)
  en <- fx_enrollment(n = 2)
  inc <- fx_income(n = 2)
  expect_equal(cl$PersonalID, en$PersonalID)
  expect_equal(inc$EnrollmentID, en$EnrollmentID)
  expect_equal(fx_project()$ProjectID, unique(en$ProjectID))
  expect_equal(fx_inventory()$ProjectID, fx_project()$ProjectID)
})

test_that("raw builders carry every spec column, typed", {
  en <- fx_enrollment()
  spec_cols <- c(names(HMISdata::hmis_csv_specs$Enrollment$cols),
                 names(HMISdata::hmis_csv_specs$Exit$cols))
  expect_true(all(spec_cols %in% names(en)))
  expect_s3_class(en$EntryDate, "Date")
  expect_type(fx_income()$IncomeFromAnySource, "integer")
  expect_s3_class(fx_scores()$ScoreDate, "Date")
})

test_that("fx_client() holds no names or SSNs", {
  cl <- fx_client()
  expect_false(any(c("LastName", "MiddleName", "NameSuffix") %in% names(cl)))
  expect_equal(cl$FirstName, "ok")
  expect_equal(cl$SSN, "ok")
})

test_that("zero-row builders still have typed columns", {
  r <- fx_referrals()
  expect_equal(nrow(r), 0)
  expect_type(r$R_ReferralDaysElapsed, "integer")
  expect_equal(nrow(fx_mahoning_projects()), 0)
  expect_equal(nrow(fx_referrals(n = 1, R_DaysInQueue = 30)), 1)
})

# fx_deps -----------------------------------------------------------------

test_that("fx_deps() has everything data_quality() requires", {
  # data_quality() starts with `required <- c(...)`; read it from there.
  first <- body(data_quality)[[2]]
  expect_identical(as.character(first[[2]]), "required")
  required <- eval(first[[3]])

  expect_true(all(required %in% names(fx_deps())),
              info = paste(setdiff(required, names(fx_deps())), collapse = ", "))
})

test_that("fx_deps() has every argument any DQ check takes", {
  ns <- asNamespace("HMISserve")
  checks <- grep("^dq_", ls(ns, all.names = TRUE), value = TRUE)
  args <- unique(unlist(lapply(checks, function(f) {
    fmls <- rlang::fn_fmls(get(f, envir = ns))
    names(fmls)[!vapply(fmls, is.logical, logical(1))]
  })))
  # Built from the deps by data_quality(), or passed in from HMISprep.
  derived <- c("served_in_date_range", "ssvf_served_in_date_range", "data_types")

  missing <- setdiff(args, c(names(fx_deps()), derived))
  expect_equal(missing, character(), info = paste(missing, collapse = ", "))
})

test_that("fx_deps() overrides replace one table and reject typos", {
  d <- fx_deps(IncomeBenefits = fx_income(IncomeFromAnySource = 99))
  expect_equal(d$IncomeBenefits$IncomeFromAnySource, 99L)
  expect_error(fx_deps(Incomebenefits = fx_income()), "Unknown dependency")
})

test_that("the raw tables produce exactly fx_served()", {
  d <- fx_deps_served()
  served <- d$served_in_date_range
  expected <- fx_served()

  expect_setequal(names(served), names(expected))
  expect_equal(as.data.frame(served[names(expected)]),
               as.data.frame(expected))
})

# Clean defaults are clean ------------------------------------------------

test_that("no check flags the default record", {
  d <- fx_deps_served()
  for (fn in fx_check_fns()) {
    out <- fx_run_check(fn, d)
    expect_equal(nrow(out), 0, label = fn)
  }
  expect_equal(nrow(fx_run_check("dq_check_eligibility", d)), 0)
})

test_that("a scenario set through fx_deps() reaches the check", {
  d <- fx_deps_served(fx_deps(
    Disabilities = fx_disabilities(DisabilityResponse = 1, IndefiniteAndImpairs = 1)
  ))
  out <- fx_run_check("dq_detail_missing_disabilities", d)
  expect_equal(out$Issue, "Conflicting Disability of Long Duration yes/no")
})

test_that("fx_rm_dates() two-year window matches nth_Month() on the run date", {
  withr::local_envvar(HMISSERVE_RUN_DATE = as.character(fx_as_of))
  calc <- fx_rm_dates()$calc
  months <- nth_Month(1:24)

  expect_equal(calc$two_yrs_prior_start, as.Date(lubridate::int_start(months[24])))
  expect_equal(calc$two_yrs_prior_end, as.Date(lubridate::int_end(months[1])))
  expect_equal(
    calc$two_yrs_prior_range,
    lubridate::interval(calc$two_yrs_prior_start, calc$two_yrs_prior_end)
  )
})