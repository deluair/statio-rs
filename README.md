# statio-rs

Read and write Stata DTA (113–119), SAS7BDAT with companion SAS7BCAT labels, and SPSS SAV and ZSAV. Convert to Arrow IPC files or Zstd Parquet, or consume projected Arrow record batches in Rust.

## CLI

Build with stable Rust, a C compiler and iconv headers. Output paths must be new.

```sh
cargo build --release --bin statio
target/release/statio survey.dta survey.parquet --columns age,income
target/release/statio claims.sas7bdat claims.arrow --catalog formats.sas7bcat
target/release/statio survey.parquet subset.dta --version 119
target/release/statio claims.arrow claims.zsav --batch-size 8192
```

Extensions choose the codec. DTA output defaults to 118. Use 119 above 32,767 variables. SAS output with value labels also creates a same-stem catalog. Pass that catalog explicitly on import. The default batch target is 65,536 rows. IPC input respects the source file’s batch boundaries.

## Rust

The workspace library is `statio-core`. Keep input files immutable until all mapped batches are released.

```rust
use statio_core::{Input, Options, convert};

fn main() -> anyhow::Result<()> {
    let options = Options {
        columns: vec!["age".into(), "income".into()],
        ..Options::default()
    };
    let file = Input::open("survey.dta")?;
    let scan = file.scan(&options)?;
    for batch in scan.batches {
        println!("{} rows", batch?.num_rows());
    }
    convert("survey.dta", "survey.parquet", &options)
}
```

## Data path

- Projection resolves field names once and retains file order. DTA locates a cell at `data_start + row × stride + field_offset`. It indexes strL objects by variable and observation, then decodes bounded groups in parallel. SAS uses page-aware scans with RLE and RDC decompression. Compressed SAV expands case slots on demand. ZSAV uses zlib blocks.
- Aligned, uncompressed IPC buffers can share the mapping. Row-oriented inputs require new column buffers. Parquet readers decode up to four row groups concurrently and deliver them in order.
- Arrow field metadata carries `label`, `labels` (a JSON key-to-text map), `format` and `width` where available. System missing numbers become null. Stata and SAS letter missings use valid Float64 NaNs with payload `0x7ff8535441540000 | lowercase_ascii`. Use `statio_core::tag` to inspect them. Software that canonicalizes NaNs can erase the tag.
- Text strL uses Utf8 and binary strL uses Binary. Mixed columns use Binary with a per-value prefix of `0x81` for bytes or `0x82` for UTF-8, identified by `stata.strl=mixed`. The writer spools GSO payloads to a temporary file.

## Local verification

Run `scripts/verify.sh` with Rustfmt, Clippy, Clang and uv. It checks for hosted workflows and runner artifacts, tests the release build, checks statistical round trips and regenerates [benchmarks/results.json](benchmarks/results.json). See the [ledger](docs/CODEBASE_LEDGER.md) for external fixtures and verification boundaries.

## Export width benchmark

For UTF-8 offsets `o`, the required byte width is `max(o[i+1] − o[i])`. Rust and C reduce adjacent differences without a temporary array. NumPy uses `diff` and SciPy uses CSR row counts over the same offsets. The input repeats the vendored C source line lengths 256 times, giving 1,276,160 rows. Every implementation returned 140 bytes.

[Measured results](benchmarks/results.json) on Apple M5 Max, four warmups and eleven timed calls per implementation. Times exclude startup, input preparation and I/O. These ratios apply only to the width scan. End-to-end conversion throughput remains unmeasured.

| Implementation | Median (µs) | Median / Rust |
| --- | ---: | ---: |
| Rust | 72.250 | 1.00× |
| Clang -O3 | 95.000 | 1.31× |
| NumPy | 220.708 | 3.05× |
| SciPy CSR | 198.292 | 2.74× |

## Limits

- Statistical exports target flat columns. Numeric data use Float64, and inexact 64-bit integer casts fail. Arrow and Parquet export to statistical files uses a prepass for row count and string widths. Native formats can conflate empty strings and nulls.
- Legacy Stata text uses Windows-1252. The GSO index grows with object count. Storage widths, characteristics, timestamps and unused label tables are outside the round-trip contract.
- SAS reads numeric dates as stored. Binary SAS and catalog output uses the [vendored ReadStat writer](crates/statio-core/vendor/readstat/LICENSE), compiled locally. It writes uncompressed datasets and exact-key catalogs with generated format names. Oversized catalog blocks fail. The dataset and catalog are staged separately and cannot be published atomically as a pair.
- SPSS input is little-endian. Temporal fields use Arrow Date32 or microsecond timestamps and durations. SPSS output rejects tagged NaNs. Format-specific label, name and string size limits apply.
