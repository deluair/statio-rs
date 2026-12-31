# Codebase ledger

## Architecture

| Module under `crates/statio-core/src` | Responsibility |
| --- | --- |
| `lib.rs` | Mapped input ownership, checked projection, IPC buffer slicing, ordered Parquet channels, type normalization and output staging |
| `text.rs` | CSV records and JSON visitors, two-pass inference, late keys, projected Arrow builders and a bounded delivery channel |
| `ols.rs` | Complete cases, thin SVD, leverage diagnostics, robust standard errors, cluster adjustments and pairs bootstrap |
| `stata.rs` | DTA schema and label parsing, row offsets, GSO lookup, parallel batch construction, little-endian writer and GSO spool |
| `sas.rs` | Mapped SAS scan, catalog keys, validity masks, Arrow buffer ownership |
| `sas_write.rs` | ReadStat writer handles, optional RLE/RDC, buffered output callback, exact-key companion catalog |
| `spss.rs` | Dictionary and case decoding, SPSS missing specifications, row packing, ZSAV zlib blocks and trailer |

The CLI dispatches to `convert` or `ols::fit`. The benchmark binary calls the production `dense_doubles` kernel and `Input::scan`. The release profile enables fat LTO and one codegen unit. The [ReadStat source](https://github.com/WizardMac/ReadStat/tree/b076cefccfe0f9c5fbbc5e2b0a84105936b8db41/src) subset retains its MIT license. Local changes trim whitespace and make oversized catalog blocks fail instead of dropping entries.

## Local verification · 2026-12-31

The previous speed test repeated vendored line lengths and timed a reduction over offsets. The small source inventory remains an interoperability test. All reported performance samples now use the [French industry panel](../data/MANIFEST.md). The input covers 6,748 trading dates. Reshaping to date, industry and return yields 330,652 rows without duplication.

- **Text and staging.** The gate independently parses the CSV and checks every cell against the gzip scanner. It exercises quoted newlines, escaped quotes, zero-padded IDs, late JSON keys, sparse records, duplicate keys, invalid projections, nulls, tagged NaNs, empty batch limits and existing destinations. Gzip is decoded to an anonymous temporary file. The second text pass sends at most one queued batch. Statistical exports remeasure legacy text when transcoding can expand its byte width.
- **DTA.** The narrow path fuses little-endian double transposition with range detection. Wider and projected doubles use row tiles targeting 32 KiB. Any exceptional batch falls back to the typed missing-aware path. Tests cover dense shape rejection, signed zero, unaligned input, the real 50-column panel, mixed binary/text strL across 117–119, duplicate and dangling GSO keys, a 40-bit observation reference, and the 118/119 variable limit. Dot-letter label keys survive a DTA to SAS catalog conversion.
- **SAS and SPSS.** Both vendored SAS compressors are checked against pyreadstat using compressible UTF-8 and nulls. A separate local panel check also confirmed RLE and RDC output against pyreadstat on all 330,652 rows. Compressed SAS output retains row subheaders in memory. Keep the default uncompressed mode for streaming. Panel checks follow variable and value labels through DTA 114/118/119, SAS plus catalog, SAV and ZSAV into Zstd Parquet and projected IPC.
- **Inference.** Banks on Oil and Chips uses calendar month as the grouping variable. The harness checks coefficients, HC0–HC3, Bartlett HAC(5) and CRV1 against statsmodels. CRV2 and CRV3 use independent explicit NumPy eigendecompositions of monthly residual-maker blocks. Rust instead factors the corresponding thin left-singular-vector submatrix. The 12-draw bootstrap is a reproducibility smoke test. A separate collinear input checks the minimum-norm solution and joint deletion.
- **Timings.** Three warmups precede nine in-process samples. Rust and C use native CPU flags, identical three-column double bodies, preallocated outputs and the same range check. The C reference covers the kernel only. The R reader uses DTA 114 because `foreign` cannot read 119. Python uses NumPy, pandas, pyreadstat and PyArrow. Full reads time opening and building native batches or frames. Full materializations are serialized outside timing for exact comparison with the input. No timing threshold is asserted because local load varies.
- **Snapshot.** `scripts/verify.sh --refresh` records versions, hardware, samples, medians, ratios, regression errors, source hashes and output checksums in [results.json](../benchmarks/results.json) and renders README tables. The default gate repeats measurements and checks the saved tables, stable input and output hashes, sample counts, medians and ratios. File headers can include generated timestamps, so complete file hashes identify the measured run. The archived numbers are a single run, not a performance guarantee.

## Earlier checks · 2026-12-30

- Projected fields retain input order. Parquet workers decode disjoint groups, each with one queued batch. The consumer drains groups in file order. Stata windows contain at most four groups.
- System numeric missing maps to Arrow null. A valid Float64 carries each tagged missing. The release tests compare all 26 alphabetic tag bit patterns and null after DTA 113–119 or SAS, Parquet and IPC. A second test compares the binary strL payload byte for byte for releases 117–119.
- `benchmarks/check.py` checks real source file names, line counts and directory labels. It exercises IPC, multiple Zstd row groups, projection, every DTA release in scope, SAS plus catalog, SAV, ZSAV, independent SPSS compression and the 32,768th column. pyreadstat supplies the external statistical reader except for DTA 116.
- Additional local checks used the [Stata Press automobile file](https://www.stata-press.com/data/r18/auto.dta) (SHA-256 `9487873bf65ef161421da15e32254d868cc6f09be919998dbfc3ebc2883396cd`). All 74 rows, 12 columns and variable labels agreed via pyreadstat after Zstd Parquet and each statistical output.
- [pandas SAS fixtures](https://github.com/pandas-dev/pandas/tree/main/pandas/tests/io/sas/data) test1, test2 and test3 gave identical 10 × 100 Arrow values. Page inspection confirmed MIX (0x0200), SASYZCRL and SASYZCR2 respectively. [haven SAS fixtures](https://github.com/tidyverse/haven/tree/main/tests/testthat/sas) tagged-na, utf8-catalog and hadley preserved numeric bit patterns, text and attached label maps after SAS to Parquet to SAS with catalogs.
- External fixtures are separate from the local gate. The reproducible kernel measurements and environment are in [results.json](../benchmarks/results.json).

## Open verification boundaries

Independent DTA 116 compatibility, SAS range formats and deleted-row behavior, and peak memory or throughput on multi-GB archives remain unverified. No licensed Stata binary was found on PATH. The external pandas and haven fixtures above were not rerun in the local gate. Big-endian SAV input is rejected. Statistical output loses physical numeric widths and does not reconstruct unreferenced dictionaries.
