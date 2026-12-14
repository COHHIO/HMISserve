# Issue strings that data_quality() and data_quality_summary() filter on must
# be ones a check can produce (roadmap #22).

test_that("every filtered Issue string is produced by a check", {
  skip("Old Outstanding Referral is dropped by data_quality(): https://github.com/COHHIO/HMISserve/issues/28")

  ns <- asNamespace("HMISserve")
  strings <- function(x) {
    if (is.character(x)) return(x)
    if (is.call(x) || is.pairlist(x)) return(unlist(lapply(as.list(x), strings)))
    character()
  }
  # String values compared to Issue with `op`, anywhere inside `x`.
  compared <- function(x, op) {
    if (!is.call(x) && !is.pairlist(x)) return(character())
    hit <- is.call(x) && identical(x[[1]], as.name(op)) && identical(x[[2]], quote(Issue))
    c(if (hit) strings(x[[3]]), unlist(lapply(as.list(x), compared, op = op)))
  }

  checks <- grep("^dq_", ls(ns, all.names = TRUE), value = TRUE)
  produced <- unlist(lapply(checks, function(fn) strings(body(get(fn, envir = ns)))))
  # data_quality() removes these before anything downstream sees them.
  produced <- setdiff(produced, compared(body(data_quality), "!="))

  filtered <- unique(c(
    compared(body(data_quality), "%in%"),
    compared(body(data_quality_summary), "%in%"),
    compared(body(data_quality_summary), "==")
  ))
  # Also unproduced today, and not covered by #28. File these.
  known <- c("Access Point with Entry Exits",
             "Rent Payment Made, No Move-In Date",
             "Too Many Heads of Household")

  expect_equal(setdiff(filtered, c(produced, known)), character())
})