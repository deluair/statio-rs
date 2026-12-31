# statio-rs

Convert Stata DTA 113–119, SAS7BDAT with optional SAS7BCAT labels, and SPSS SAV/ZSAV to and from Arrow IPC and Zstd Parquet. Read CSV, JSON records and gzip-compressed text through the same Rust scanner. Project columns by name and consume ordered record batches.

## Quick start

Build with stable Rust, a C compiler and iconv headers. Use fresh output paths. The first four commands use the [included French industry panel](data/MANIFEST.md).

```sh
cargo build --release --bin statio
target/release/statio data/ff49.csv.gz returns.parquet --columns date,Banks,Oil,Chips
target/release/statio returns.parquet returns.dta --version 119
target/release/statio returns.dta returns.arrow --batch-size 8192
target/release/statio ols returns.arrow Banks Oil,Chips --hac 5 --bootstrap 499 --seed 17

target/release/statio records.jsonl records.zsav
target/release/statio survey.sav survey.sas7bdat --sas-compression rle
target/release/statio survey.sas7bdat survey.parquet --catalog survey.sas7bcat
```

DTA defaults to release 118. Use 119 above 32,767 variables. SAS compression accepts `none` (default), `rle` or `rdc`. A labeled SAS export creates a same-stem catalog. Supply that catalog explicitly on import. The default batch target is 65,536 rows. IPC keeps source batch boundaries.

```rust
use statio_core::{Input, Options, convert};

fn main() -> anyhow::Result<()> {
    let options = Options {
        columns: vec!["date".into(), "Banks".into()],
        ..Options::default()
    };
    let file = Input::open("data/ff49.csv.gz")?;
    for batch in file.scan(&options)?.batches {
        println!("{} rows", batch?.num_rows());
    }
    convert("data/ff49.csv.gz", "banks.parquet", &options)
}
```

## Empirical results

The [manifest](data/MANIFEST.md) identifies the staged daily return series from January 2000 through October 2026. The figures below are generated from [results.json](benchmarks/results.json).

<!-- results:start -->
All 330,652 returns from 6,748 dates and 49 industries enter the benchmark. Each observation appears once. Means are arithmetic daily returns. Standard deviations use the sample denominator.

| Industry | Mean | Std. dev. | Minimum | Maximum |
|---|---:|---:|---:|---:|
| Banks | 0.0440% | 1.8338% | -16.96% | 16.94% |
| Oil | 0.0530% | 1.7842% | -19.89% | 19.12% |
| Chips | 0.0582% | 1.9623% | -14.03% | 16.85% |
| FabPr | 0.0410% | 2.2728% | -30.65% | 15.79% |
| Gold | 0.0584% | 2.5269% | -14.16% | 25.59% |

The smallest observation was -30.65% for FabPr on 2022-11-09. The largest was 25.59% for Gold on 2008-11-21.

In a descriptive regression of Banks on Oil and Chips with an intercept, R² was 0.4420. Standard errors clustered by calendar month use 322 clusters. The largest absolute difference from independent coefficient and standard error checks was 3.89e-16.

| Term | Estimate | HC3 SE | HAC(5) SE | CRV1 SE |
|---|---:|---:|---:|---:|
| Intercept | 0.00000739 | 0.00016693 | 0.00015782 | 0.00014235 |
| Oil | 0.41497482 | 0.01831859 | 0.02172157 | 0.02897938 |
| Chips | 0.36445050 | 0.01393482 | 0.01714570 | 0.02400733 |

### Same-host results

Apple M4, 10 logical CPUs. 9 measured calls per engine after 3 warmups. A ratio above 1 means Rust took less time. Each row compares with Rust on the same task.

| Task | Engine | Median ms | Engine / Rust | Max absolute error |
|---|---|---:|---:|---:|
| Dense decode | Rust | 0.175542 | 1.00× | 0 |
| Dense decode | Clang | 0.204000 | 1.16× | 0 |
| Dense decode | NumPy | 0.491041 | 2.80× | 0 |
| Dense decode | R | 5.470037 | 31.16× | 0 |
| DTA 114 | Rust | 0.425583 | 1.00× | 0 |
| DTA 114 | pandas | 1.265958 | 2.97× | 0 |
| DTA 114 | pyreadstat | 154.019375 | 361.90× | 0 |
| DTA 114 | R foreign | 48.074961 | 112.96× | 0 |
| DTA 119 | Rust | 0.442125 | 1.00× | 0 |
| DTA 119 | pyreadstat | 155.450833 | 351.60× | 0 |
| DTA 119 | pandas | 1.257084 | 2.84× | 0 |
| SAS7BDAT | Rust | 0.571709 | 1.00× | 0 |
| SAS7BDAT | pyreadstat | 49.232708 | 86.11× | 0 |
| SAV | Rust | 1.114625 | 1.00× | 0 |
| SAV | pyreadstat | 160.091000 | 143.63× | 0 |
| ZSAV | Rust | 7.004084 | 1.00× | 0 |
| ZSAV | pyreadstat | 52.985833 | 7.56× | 0 |
| IPC | Rust | 0.028500 | 1.00× | 0 |
| IPC | PyArrow | 0.201958 | 7.09× | 0 |
| Zstd Parquet | Rust | 0.540333 | 1.00× | 0 |
| Zstd Parquet | PyArrow | 0.676250 | 1.25× | 0 |
<!-- results:end -->

### What the timings cover

- **Dense decode** transposes the real DTA body from rows of three little-endian doubles (date, industry code, return) into contiguous columns and checks for exceptional numbers. Rust and Clang use single-threaded fused loops with preallocated output and native CPU targeting. NumPy uses a preallocated transpose destination and absolute-value scratch. Base R uses `readBin`, a range check and `t`, including allocation. Clang is a kernel reference only.
- **File reads** include warm-cache open, metadata parsing and materialization in each engine's native representation. DTA 114 permits comparison with R `foreign`. The modern DTA, SAS and SPSS comparisons use raw numeric codes without applying labels or opening external catalogs. IPC uses memory mapping. Parquet includes Zstd decompression. Engines use their default parallelism.
- Process launch, fixture creation, output serialization and checksums fall outside the timers. The harness compares every value of the final materialization, its SHA-256 and the return checksum against the source. The snapshot records raw samples, versions, flags and file hashes. These tests measure one narrow, complete numeric panel. They do not establish cold-disk performance, conversion throughput, or performance on string-heavy surveys. No licensed Stata timing was available.

## Semantics and limits

- Mapped inputs must remain immutable while scans or their batches exist. Aligned, uncompressed IPC buffers can share the mapping. Row-oriented inputs require column buffers. DTA and Parquet decode up to four groups concurrently in file order. Projection avoids building unrequested arrays. SAS page decompression and text inference still inspect source records.
- CSV requires a header and rectangular rows. JSON accepts flat object arrays and streams of objects (`.json`, `.jsonl`, `.ndjson`). Append `.gz` to any text extension. Gzip uses temporary disk space for the expanded file. Two passes infer types and widths, then produce batches. JSON keys follow first appearance. Duplicate keys and nested fields fail. Numeric-looking strings and numbers share inference. Leading-zero integer IDs and integer strings above 2⁵³ stay text. Booleans become text. Blanks, `.`, `NA`, `N/A`, `NaN` and `null` are missing even in string fields. Statistical dot-letter codes become tags in numeric columns.
- Arrow fields use `label`, `labels` (JSON key-to-label map), `format` and `width` when available. System missing numbers become null. Stata and SAS letter missings use valid Float64 NaNs with payload `0x7ff8535441540000 | lowercase_ascii`. Inspect with `statio_core::tag`. NaN canonicalization can erase tags. Statistical output uses flat columns and checks 64-bit integer casts for exactness. Empty strings and nulls can merge.
- DTA text before 118 uses Windows-1252. Text strL maps to Utf8, binary to Binary, and mixed to Binary tagged with `0x81` (bytes) or `0x82` (UTF-8) and `stata.strl=mixed`. The GSO index grows with object count. Output spools blobs to disk. Physical widths, timestamps, characteristics and unused label tables are outside the round-trip contract.
- SAS reads dates as stored. The [vendored ReadStat writer](crates/statio-core/vendor/readstat/LICENSE) buffers compressed row subheaders until close. Compression may enlarge narrow files. Catalog output supports exact keys and generated format names. Oversized catalog blocks fail. Dataset and catalog publication is separate. SPSS accepts little-endian input and rejects tagged NaNs on output. Temporal fields use Date32 or microsecond timestamps and durations.

## Optional regression diagnostics

`statio ols INPUT Y X1,X2 [--cluster ID] [--hac LAGS] [--bootstrap REPS] [--seed N]` reads distinct numeric columns and drops rows with any null or nonfinite selected value. It fits an intercept first, then slopes in argument order. The design must fit memory. A thin SVD uses the cutoff `max(n,p) × ε × largest singular value` and returns the minimum-norm solution with rank, residual degrees of freedom, retained condition number, leverage, RSS and R². Aliased coefficients are not individually identified.

HC0–HC3 are always reported. Optional HAC uses Bartlett weights in retained row order without a small-sample multiplier. One-way CRV1 uses G/(G−1) × (n−1)/(n−rank). CRV2 and CRV3 adjust cluster residuals by the inverse square root and inverse of the residual-maker block, respectively. CRV3 also scales variance by (G−1)/G. Singular leverage adjustments return JSON null. The seeded pairs bootstrap resamples individual rows, reports sample standard deviations and fails if a draw changes rank. It does not account for serial or cluster dependence.

## Local verification

Run `./scripts/verify.sh` with Rustfmt, Clippy, Clang, Python and uv. R with `foreign` participates when Rscript is on PATH. The gate runs release tests, independent codec and inference checks, fresh measurements and snapshot checks. Run `./scripts/verify.sh --refresh` to replace the JSON and generated tables together. See the [codebase ledger](docs/CODEBASE_LEDGER.md) for test boundaries.
