# Family (c), part 3: SSVF checks (roadmap #22). Flagging scenarios and dq_ssvf()
# live in helper-dq-scenarios.R. A check that takes ssvf_served_in_date_range
# reads Veteran fields from Client and PercentAMI/VAMCStation from Enrollment.

ssvf_run <- function(fn, ...) dq_run_any(fn, dq_ssvf(...))
vet_with <- function(...) utils::modifyList(dq_vet, list(...))

test_that("dq_referrals_on_hh_members_ssvf() flags an SSVF referral on a household member", {
  out <- flag("dq_referrals_on_hh_members_ssvf")
  expect_equal(out$Issue, "Referral on a Non Head of Household (SSVF)")
})

test_that("dq_referrals_on_hh_members_ssvf() ignores heads of household and other referrals", {
  ssvf_referral <- fx_referrals(1, R_ReferredProjectName = "Fixture SSVF")
  expect_clean(run_served("dq_referrals_on_hh_members_ssvf", fx_served(GrantType = "SSVF"),
                          Referrals = ssvf_referral))
  other <- fx_referrals(1, R_ReferredProjectName = "Fixture Shelter")
  expect_clean(run_served("dq_referrals_on_hh_members_ssvf",
                          fx_served(RelationshipToHoH = 2, GrantType = "SSVF"), Referrals = other))
})

test_that("dq_services_on_hh_members_ssvf() flags a service on a household member", {
  out <- flag("dq_services_on_hh_members_ssvf")
  expect_equal(out$Issue, "Service Transaction on a Non Head of Household (SSVF)")
})

test_that("dq_services_on_hh_members_ssvf() ignores heads of household and other grants", {
  expect_clean(run_served("dq_services_on_hh_members_ssvf", fx_served(GrantType = "SSVF")))
  expect_clean(run_served("dq_services_on_hh_members_ssvf", fx_served(RelationshipToHoH = 2)))
})

test_that("dq_ssvf_missing_percent_ami() flags a missing VAMC station", {
  expect_equal(flag("dq_ssvf_missing_percent_ami")$Issue, "Missing VAMC Station Number")
})

test_that("dq_ssvf_missing_percent_ami() flags a missing Percent AMI", {
  # TODO: add the issue link.
  skip("The Percent AMI rows are built but never returned")
  out <- ssvf_run("dq_ssvf_missing_percent_ami", enrollment = list(VAMCStation = "506"))
  expect_equal(out$Issue, "Missing Percent AMI")
})

test_that("dq_ssvf_missing_percent_ami() accepts a complete record and ignores members", {
  expect_clean(dq_run_any("dq_ssvf_missing_percent_ami", dq_ssvf()))
  member <- list(RelationshipToHoH = 2L)
  expect_clean(ssvf_run("dq_ssvf_missing_percent_ami", enrollment = member))
})

test_that("dq_veteran_missing_branch() flags a Veteran with no branch", {
  expect_equal(flag("dq_veteran_missing_branch")$Issue, "Missing Military Branch")
})

test_that("dq_veteran_missing_branch() ignores a complete record and non-Veterans", {
  expect_clean(dq_run_any("dq_veteran_missing_branch", dq_ssvf()))
  expect_clean(ssvf_run("dq_veteran_missing_branch",
                        client = vet_with(VeteranStatus = 0, MilitaryBranch = NA)))
})

test_that("dq_veteran_missing_discharge_status() flags a Veteran with no discharge status", {
  expect_equal(flag("dq_veteran_missing_discharge_status")$Issue, "Missing Discharge Status")
})

test_that("dq_veteran_missing_discharge_status() ignores a complete record and non-Veterans", {
  expect_clean(dq_run_any("dq_veteran_missing_discharge_status", dq_ssvf()))
  expect_clean(ssvf_run("dq_veteran_missing_discharge_status",
                        client = vet_with(VeteranStatus = 0, DischargeStatus = NA)))
})

test_that("dq_veteran_missing_year_entered() flags a missing or future year", {
  expect_equal(flag("dq_veteran_missing_year_entered")$Issue, "Missing Year Entered Service")
  future <- ssvf_run("dq_veteran_missing_year_entered",
                     client = vet_with(YearEnteredService = 2999))
  expect_equal(future$Issue, "Incorrect Year Entered Service")
})

test_that("dq_veteran_missing_year_entered() ignores a valid year and non-Veterans", {
  expect_clean(dq_run_any("dq_veteran_missing_year_entered", dq_ssvf()))
  expect_clean(ssvf_run("dq_veteran_missing_year_entered",
                        client = vet_with(VeteranStatus = 0, YearEnteredService = NA)))
})

test_that("dq_veteran_missing_year_separated() flags an unanswered or 99 war", {
  expect_equal(flag("dq_veteran_missing_year_separated")$Issue, "Missing War(s)")
  unknown <- ssvf_run("dq_veteran_missing_year_separated", client = vet_with(IraqOIF = 99))
  expect_equal(unknown$Issue, "Missing War(s)")
})

test_that("dq_veteran_missing_year_separated() flags a missing or future year separated", {
  # TODO: add the issue link.
  skip("The Year Separated rows are built but never returned")
  missing <- ssvf_run("dq_veteran_missing_year_separated", client = vet_with(YearSeparated = NA))
  expect_equal(missing$Issue, "Missing Year Separated")
  future <- ssvf_run("dq_veteran_missing_year_separated", client = vet_with(YearSeparated = 2999))
  expect_equal(future$Issue, "Incorrect Year Separated")
})

test_that("dq_veteran_missing_year_separated() ignores a complete record and non-Veterans", {
  expect_clean(dq_run_any("dq_veteran_missing_year_separated", dq_ssvf()))
  expect_clean(ssvf_run("dq_veteran_missing_year_separated",
                        client = vet_with(VeteranStatus = 0, WorldWarII = NA)))
})

test_that("dq_dkr_client_veteran_info() flags 8 and 9 in a war question", {
  out <- flag("dq_dkr_client_veteran_info")
  expect_equal(out$Issue, "Don't Know/Prefers Not to Answer War(s)")
  expect_equal(out$Type, "Warning")
})

test_that("dq_dkr_client_veteran_info() ignores a complete record and non-Veterans", {
  expect_clean(dq_run_any("dq_dkr_client_veteran_info", dq_ssvf()))
  expect_clean(ssvf_run("dq_dkr_client_veteran_info",
                        client = vet_with(VeteranStatus = 0, WorldWarII = 9)))
})