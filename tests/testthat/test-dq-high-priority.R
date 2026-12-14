# Family (a): High Priority and household checks (roadmap #22). Flagging
# scenarios live in helper-dq-scenarios.R.

flag <- function(fn) dq_run_any(fn, dq_flags[[fn]]())
run_served <- function(fn, served, ...) dq_run_any(fn, dq_with(served, ...))

# Children only -----------------------------------------------------------

test_that("dq_hh_children_only() flags a household with no adult", {
  out <- flag("dq_hh_children_only")
  expect_equal(out$EnrollmentID, "E001")
  expect_equal(out$Issue, "Children Only Household")
})

test_that("dq_hh_children_only() ignores a household with an adult", {
  served <- dq_household(RelationshipToHoH = c(1, 2), AgeAtEntry = c(18, 10))
  expect_equal(nrow(run_served("dq_hh_children_only", served)), 0)
})

test_that("dq_hh_children_only() ignores RHY projects", {
  served <- fx_served(AgeAtEntry = 10, GrantType = "RHY")
  expect_equal(nrow(run_served("dq_hh_children_only", served)), 0)
})

# Head of household -------------------------------------------------------

test_that("dq_hh_no_hoh() flags every member of a household with no HoH", {
  out <- run_served("dq_hh_no_hoh", dq_household(RelationshipToHoH = c(2, 3)))
  expect_setequal(out$EnrollmentID, c("E001", "E002"))
  expect_equal(unique(out$Issue), "No Head of Household")
})

test_that("dq_hh_no_hoh() ignores a household with a HoH", {
  served <- dq_household(RelationshipToHoH = c(1, 2))
  expect_equal(nrow(run_served("dq_hh_no_hoh", served)), 0)
})

test_that("dq_hh_missing_rel_to_hoh() flags only the member missing it", {
  out <- flag("dq_hh_missing_rel_to_hoh")
  expect_equal(out$EnrollmentID, "E002")
  expect_equal(out$Issue, "Missing Relationship to Head of Household")
})

test_that("dq_hh_missing_rel_to_hoh() leaves HoH-less households to dq_hh_no_hoh()", {
  served <- dq_household(RelationshipToHoH = c(2, 99))
  expect_equal(nrow(run_served("dq_hh_missing_rel_to_hoh", served)), 0)
})

test_that("dq_hh_active_client_no_hoh() flags a member left after the HoH exits", {
  out <- flag("dq_hh_active_client_no_hoh")
  expect_equal(out$EnrollmentID, "E002")
  expect_equal(out$Issue, "Client remains active after Head of Household's exit or deletion")
})

test_that("dq_hh_active_client_no_hoh() ignores members of an active HoH", {
  served <- dq_household(RelationshipToHoH = c(1, 2))
  expect_equal(nrow(run_served("dq_hh_active_client_no_hoh", served)), 0)
})

test_that("dq_hh_active_client_no_hoh() ignores members who exited too", {
  served <- dq_household(RelationshipToHoH = c(1, 2), ExitDate = "2026-05-01")
  expect_equal(nrow(run_served("dq_hh_active_client_no_hoh", served)), 0)
})

# Duplicates --------------------------------------------------------------

test_that("dq_duplicate_ees() flags both copies", {
  out <- flag("dq_duplicate_ees")
  expect_setequal(out$EnrollmentID, c("E001", "E002"))
  expect_equal(unique(out$Issue), "Duplicate Entry Exits")
})

test_that("dq_duplicate_ees() ignores different entry dates", {
  served <- dq_two_stays(EntryDate = as.Date(c("2026-01-01", "2026-02-01")))
  expect_equal(nrow(run_served("dq_duplicate_ees", served)), 0)
})

# PATH contact ------------------------------------------------------------

test_that("dq_missing_path_contact() flags a PATH enrollment with no contact", {
  expect_equal(flag("dq_missing_path_contact")$Issue, "Missing PATH Contact")
})

test_that("dq_missing_path_contact() accepts a contact during the stay", {
  # fx_contacts() dates its contact at entry by default.
  served <- fx_served(GrantType = "PATH")
  expect_equal(nrow(run_served("dq_missing_path_contact", served)), 0)
})

# Overlaps ----------------------------------------------------------------

test_that("dq_overlaps() flags both overlapping stays", {
  out <- flag("dq_overlaps")
  expect_setequal(out$EnrollmentID, c("E001", "E002"))
  expect_equal(unique(out$Issue), "Overlapping Project Stay & Move-In")
})

test_that("dq_overlaps() allows one stay to start the day the last one ends", {
  entry <- as.Date(c("2026-01-01", "2026-03-01"))
  exit <- as.Date(c("2026-03-01", "2026-04-01"))
  served <- dq_two_stays(ProjectType = 0, EntryDate = entry, EntryAdjust = entry,
                         ExitDate = exit, ExitAdjust = exit)
  expect_equal(nrow(run_served("dq_overlaps", served)), 0)
})