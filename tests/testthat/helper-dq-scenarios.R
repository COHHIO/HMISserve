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
  }
)