# vet_active() on fixtures. Uploads are captured, not sent. See
# helper-output-veterans.R for the four veterans.
#
# The active list holds the two veterans whose HousingStatus isn't housed
# (P001, P004). vets_housed holds P003 (exited to a permanent destination
# within 90 days) and P002 (moved in within 90 days). The Client_Offer Look
# is empty, so nobody has an offer.

vet_active_fixture <- function() {
  list(
    co_clients_served = fx_vet_served(),
    Project = fx_vet_projects(),
    VeteranCE = fx_veteran_ce(),
    Contacts = fx_contacts(n = 1),
    Enrollment_extra_Client_Exit_HH_CL_AaE = fx_vet_enrollment()
  )
}

run_vet_active <- function(args = vet_active_fixture()) {
  local_fixture_today()
  local_empty_looks()
  capture_uploads(do.call(vet_active, args))
}

test_that("vet_active publishes exactly the contract's files", {
  up <- run_vet_active()
  expect_setequal(names(up), c("veteran_active_list.parquet", "vets_housed.parquet"))
})

test_that("vet_active outputs match their contract entries", {
  up <- run_vet_active()

  expect_matches_contract(up[["veteran_active_list.parquet"]], "veteran_active_list")
  expect_matches_contract(up[["vets_housed.parquet"]], "vets_housed")
})

test_that("the active list holds the veterans who aren't housed", {
  active <- run_vet_active()[["veteran_active_list.parquet"]]$data

  expect_setequal(active$PersonalID, c("P001", "P004"))
  expect_equal(anyDuplicated(active$PersonalID), 0)
  expect_true(all(active$County == vet_county()))
  expect_true(all(active$ListStatus == "Active - ES/TH"))
  expect_true(all(active$MostRecentOffer == "None"))
})

test_that("active date, days active and age follow the veteran's dates", {
  active <- run_vet_active()[["veteran_active_list.parquet"]]$data
  p1 <- active[active$PersonalID == "P001", ]
  p4 <- active[active$PersonalID == "P004", ]

  # P001 was identified before entering, so the list counts from then.
  expect_equal(p1$ActiveDate, as.Date("2026-03-20"))
  expect_equal(p1$DaysActive, 102)
  expect_equal(p4$ActiveDate, as.Date("2026-04-01"))
  expect_equal(p4$DaysActive, 90)
  expect_equal(p4$ActiveDateDisplay, "2026-04-01<br>(90 days)")
  expect_equal(p1$Age, 36)
})

test_that("housing plan text follows PHTrack and ExpectedPHDate", {
  active <- run_vet_active()[["veteran_active_list.parquet"]]$data

  expect_equal(active$HousingPlan[active$PersonalID == "P001"], "Fixture Plan by 2026-09-01")
  expect_equal(active$HousingPlan[active$PersonalID == "P004"], "No Housing plan")
})

test_that("chronic and long-term status are Not Chronic for a 90-day stay", {
  active <- run_vet_active()[["veteran_active_list.parquet"]]$data

  expect_true(all(as.character(active$ChronicStatus) == "Not Chronic"))
  expect_true(all(as.character(active$LongTermStatus) == "Not Long Term"))
})

test_that("vets_housed has the permanent exit and the recent move-in", {
  housed <- run_vet_active()[["vets_housed.parquet"]]$data
  p2 <- housed[housed$PersonalID == "P002", ]
  p3 <- housed[housed$PersonalID == "P003", ]

  expect_setequal(housed$PersonalID, c("P002", "P003"))
  expect_equal(p3$housed_in_last_90, 1)
  expect_equal(as.numeric(p3$time_to_house, units = "days"), 61)
  expect_equal(p2$housed_in_last_90, 0)
  expect_true(is.na(p2$time_to_house))
})

test_that("a veteran who exited more than 90 days ago is not in vets_housed", {
  args <- vet_active_fixture()
  args$Enrollment_extra_Client_Exit_HH_CL_AaE$ExitDate[3] <- as.Date("2026-03-15")
  args$Enrollment_extra_Client_Exit_HH_CL_AaE$ExitAdjust[3] <- as.Date("2026-03-15")

  housed <- run_vet_active(args)[["vets_housed.parquet"]]$data

  expect_equal(housed$PersonalID, "P002")
})

test_that("vet_active aggregates are stable", {
  up <- run_vet_active()

  # Fixture data only: four invented veterans.
  expect_snapshot_value(
    up[["veteran_active_list.parquet"]]$data[
      c("PersonalID", "ListStatus", "HousingPlan", "ActiveDate")
    ],
    style = "json2"
  )
  expect_snapshot_value(
    up[["vets_housed.parquet"]]$data[c("PersonalID", "housed_in_last_90")],
    style = "json2"
  )
})