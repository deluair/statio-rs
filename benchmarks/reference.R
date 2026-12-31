args <- commandArgs(trailingOnly=TRUE)
path <- args[1]
if (endsWith(path, ".dta")) {
    read_frame <- function() foreign::read.dta(path, convert.factors=FALSE, convert.dates=FALSE)
} else {
    bytes <- file.info(path)$size
    raw_data <- readBin(path, "raw", n=bytes)
    read_frame <- function() {
        x <- readBin(raw_data, double(), n=bytes/8, endian="little")
        stopifnot(max(abs(x)) < 2^1023)
        dim(x) <- c(3L, length(x)/3L)
        t(x)
    }
}
for (i in seq_len(3)) invisible(read_frame())
for (i in seq_len(9)) {
    start <- as.numeric(Sys.time())
    x <- read_frame()
    elapsed <- as.numeric(Sys.time()) - start
    cat(sprintf("%.0f\n", elapsed*1e9))
}
writeBin(as.double(as.matrix(x)), args[2], endian="little")
