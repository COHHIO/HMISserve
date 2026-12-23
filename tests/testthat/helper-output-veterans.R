# Fixtures shared by the vets() and vet_active() output tests (roadmap #23).
#
# Four veterans, one household each. The run date and today() are both
# 2026-06-30 (fx_as_of); every enrollment started 2026-04-01.
#
#   P001 / E001  Fixture Shelter (ES). Has a housing plan, identified
#                2026-03-20, before entering.
#   P002 / E002  Fixture RRH (type 13). Moved in 2026-05-01, still enrolled.
#   P003 / E003  Fixture Shelter. Exited 2026-06-01 to a permanent destination.
#   P004 / E004  Fixture Shelter. No housing plan.
#
# VeteranCE and tay are hand-built with only the columns the producers read:
# their real shapes come from a Looker file and from HMISprep, and the
# fixture builders don't cover them yet. VeteranCE must not repeat a column
# the enrollment table already has (AnnualPercentAMI, for one): vet_active()
# joins the two by key and a repeat becomes .x/.y.

# A county in the Balance of State with an SSVF service area, so vet_active()
# keeps the fixture veterans. Read from the package's own lookup.
vet_county <- function() {
  areas <- HMISdata::ServiceAreas
  areas$county[!is.na(areas$ssvf_service_area)][1]
}

fx_vet_projects <- function() {
  fx_pipeline_project(
    n = 2,
    ProjectName = c("Fixture Shelter", "Fixture RRH"),
    ProjectType = c(0L, 13L)
  )
}

fx_vet_enrollment <- function() {
  perm <- as.integer(HMISprep::destinations$perm[1])
  as_pipeline_types(fx_enrollment(
    n = 4,
    ProjectID = c("PRJ001", "PRJ002", "PRJ001", "PRJ001"),
    ProjectName = c("Fixture Shelter", "Fixture RRH", "Fixture Shelter", "Fixture Shelter"),
    ProjectType = c(0L, 13L, 0L, 0L),
    VeteranStatus = 1L,
    CountyServed = vet_county(),
    PHTrack = c("Fixture Plan", NA, NA, NA),
    MoveInDate = as.Date(c(NA, "2026-05-01", NA, NA)),
    MoveInDateAdjust = as.Date(c(NA, "2026-05-01", NA, NA)),
    ExitDate = as.Date(c(NA, NA, "2026-06-01", NA)),
    ExitAdjust = as.Date(c("2026-06-30", "2026-06-30", "2026-06-01", "2026-06-30")),
    Destination = c(NA, NA, perm, NA)
  ))
}

# Client with every gender and race column vets() selects. The fixture
# carries the race columns; any the HMISprep category lists add are NA.
fx_vet_client <- function() {
  client <- fx_client(n = 4, VeteranStatus = 1L)
  wanted <- c(HMISprep::col_cats$Client$gender, HMISprep::col_cats$Client$race)
  missing <- setdiff(wanted, names(client))
  if (length(missing) > 0) client[missing] <- NA_integer_
  client
}

# co_clients_served only supplies the household IDs that hold a veteran, so
# every row is an ES enrollment (a type vet_active() counts as homeless at
# entry) whatever project the enrollment table puts the veteran in.
fx_vet_served <- function() {
  fx_served(n = 4, VeteranStatus = 1L, ProjectType = 0L)
}

fx_veteran_ce <- function() {
  tibble::tibble(
    PersonalID = fx_ids("P", 4),
    UniqueID = fx_ids("U", 4),
    EnrollmentID = fx_ids("E", 4),
    PHTrack = c("Fixture Plan", NA, NA, NA),
    ExpectedPHDate = as.Date(c("2026-09-01", NA, NA, NA)),
    DateVeteranIdentified = as.Date(c("2026-03-20", NA, NA, NA)),
    VAEligible = c("Yes", NA, NA, NA),
    SSVFIneligible = NA_character_,
    HOMESID = c("fixture-homes-1", NA, NA, NA),
    ListStatus = NA_character_,
    HousingStatus = c("Homeless", "Housed", "Housed", "Homeless")
  )
}

# One transition-aged-youth head of household, P001's enrollment.
fx_tay <- function() {
  tibble::tibble(
    PersonalID = "P001",
    EnrollmentID = "E001",
    ProjectName = "Fixture Shelter",
    ProjectType = 0,
    RelationshipToHoH = 1L,
    ExitDate = as.Date(NA),
    TAY = 1
  )
}

# vet_active() reads the Client_Offer Look through hs_read(). Return an empty
# table with the Look's columns, so no veteran has an offer.
local_empty_looks <- function(env = parent.frame()) {
  testthat::local_mocked_bindings(
    hs_read = function(name, kind, col_types = NULL) {
      tibble::as_tibble(fx_spec_protos(col_types))
    },
    .package = "HMISserve",
    .env = env
  )
}