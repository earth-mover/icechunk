# Line coverage of the R package: R code from covr, and Rust code (src/rust/src) merged from
# the R tests (covr) and the Rust unit tests (cargo llvm-cov). Used by `just r-coverage`.
#
# Usage: Rscript tools/coverage.R <covr result .rds> <cargo llvm-cov .lcov>
#
# Prints a summary and the uncovered lines, and fails unless every line is covered. The
# universe of Rust lines is the one covr sees (the library as installed, with test hooks);
# lines that only exist in the unit-test build (the test modules) do not count.

args <- commandArgs(trailingOnly = TRUE)
stopifnot(length(args) == 2L)

rust_file <- function(x) sub("^.*src/rust/(local/\\.\\./)?src/", "src/rust/src/", x)

lines <- covr::tally_coverage(readRDS(args[[1]]), by = "line")
lines$rust <- grepl("src/rust/", lines$filename, fixed = TRUE)
lines$filename[lines$rust] <- rust_file(lines$filename[lines$rust])

lcov <- readLines(args[[2]], warn = FALSE)
unit <- list()
file <- NULL
for (line in lcov) {
  if (startsWith(line, "SF:")) {
    file <- rust_file(sub("^SF:", "", line))
  } else if (startsWith(line, "DA:")) {
    da <- as.numeric(strsplit(sub("^DA:", "", line), ",")[[1]])
    if (da[[2]] > 0) unit[[file]] <- c(unit[[file]], da[[1]])
  }
}

lines$unit <- mapply(function(f, l) l %in% unit[[f]], lines$filename, lines$line)
lines$covered <- lines$value > 0 | (lines$rust & lines$unit)

summary_line <- function(label, x) {
  cat(sprintf("%-32s %5d / %5d lines  %6.2f%%\n", label, sum(x), length(x), 100 * mean(x)))
}
summary_line("R (and C)", lines$covered[!lines$rust])
summary_line("Rust, from the R tests", lines$value[lines$rust] > 0)
summary_line("Rust, R tests + unit tests", lines$covered[lines$rust])

missed <- lines[!lines$covered, c("filename", "line")]
if (nrow(missed) > 0) {
  cat("\nUncovered lines:\n")
  for (i in seq_len(nrow(missed))) {
    source <- readLines(missed$filename[[i]])[[missed$line[[i]]]]
    cat(sprintf("%s:%d: %s\n", missed$filename[[i]], missed$line[[i]], trimws(source)))
  }
  quit(status = 1)
}
