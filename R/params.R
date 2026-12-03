# R/params.R
#' Shared arguments for data quality and reporting functions
#'
#' @param served_in_date_range Enrollments served in the report date range.
#' @param vars Column and variable groupings used by the check.
#' @param guidance Guidance text for each issue type.
#' @param rm_dates Report date range.
#' @param IncomeBenefits HMIS IncomeBenefits table.
#' @param Disabilities HMIS Disabilities table.
#' @param Project HMIS Project table.
#' @param Inventory HMIS Inventory table.
#' @param Referrals Referral records.
#' @param Enrollment_extra_Client_Exit_HH_CL_AaE Enrollment table joined with client, exit and household data.
#' @param mahoning_projects Project IDs in the Mahoning region.
#' @param data_types Expected column types.
#' @param assessments Assessment records.
#' @param Funder Funder identifier.
#' @param .deps Optional pre-computed dependency list.
#' @param HealthAndDV HMIS HealthAndDV table.
#' @param co_clients_served Clients served by co-enrolled projects.
#' @param Services_enroll_extras Services table joined with enrollment details.
#' @param destinations Lookup of exit destination codes and groups.
#' @param Regions Lookup of projects to regions.
#' @param Scores Assessment scores table.
#' @param VeteranCE Veteran coordinated entry records.
#' @param Contacts Contact records (e.g., PATH contacts).
#' @param Client HMIS Client table.
#' @param tay Logical; limit to transition-age youth.
#' @return A data frame of flagged records.
#' @name data_quality_tables
#' @keywords internal
NULL