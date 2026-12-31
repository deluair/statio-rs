# Codebase ledger

## Architecture

| Module under `crates/statio-core/src` | Responsibility |
| --- | --- |
| `lib.rs` | Mapped input ownership, checked projection, IPC buffer slicing, ordered Parquet channels, type normalization and output staging |
| `stata.rs` | DTA schema and label parsing, row offsets, GSO lookup, parallel batch construction, little-endian writer and GSO spool |
| `sas.rs` | Mapped SAS scan, catalog keys, validity masks, Arrow buffer ownership |
| `sas_write.rs` | ReadStat writer handles, buffered output callback, exact-key companion catalog |
| `spss.rs` | Dictionary and case decoding, SPSS missing specifications, row packing, ZSAV zlib blocks and trailer |

The CLI passes paths and options to `convert`. The benchmark binary calls the same `max_width` function used in export. The release profile enables fat LTO and one codegen unit. The [ReadStat source](https://github.com/WizardMac/ReadStat/tree/b076cefccfe0f9c5fbbc5e2b0a84105936b8db41/src) subset retains its MIT license. Local changes trim whitespace and make oversized catalog blocks fail instead of dropping entries.

## VERIFIED · 2026-12-30

- Projected fields retain input order. Parquet workers decode disjoint groups, each with one queued batch. The consumer drains groups in file order. Stata windows contain at most four groups.
- System numeric missing maps to Arrow null. A valid Float64 carries each tagged missing. The release tests compare all 26 alphabetic tag bit patterns and null after DTA 113–119 or SAS, Parquet and IPC. A second test compares the binary strL payload byte for byte for releases 117–119.
- `benchmarks/check.py` checks real source file names, line counts and directory labels. It exercises IPC, multiple Zstd row groups, projection, every DTA release in scope, SAS plus catalog, SAV, ZSAV, independent SPSS compression and the 32,768th column. pyreadstat supplies the external statistical reader except for DTA 116.
- Additional local checks used the [Stata Press automobile file](https://www.stata-press.com/data/r18/auto.dta) (SHA-256 `9487873bf65ef161421da15e32254d868cc6f09be919998dbfc3ebc2883396cd`). All 74 rows, 12 columns and variable labels agreed via pyreadstat after Zstd Parquet and each statistical output.
- [pandas SAS fixtures](https://github.com/pandas-dev/pandas/tree/main/pandas/tests/io/sas/data) test1, test2 and test3 gave identical 10 × 100 Arrow values. Page inspection confirmed MIX (0x0200), SASYZCRL and SASYZCR2 respectively. [haven SAS fixtures](https://github.com/tidyverse/haven/tree/main/tests/testthat/sas) tagged-na, utf8-catalog and hadley preserved numeric bit patterns, text and attached label maps after SAS to Parquet to SAS with catalogs.
- External fixtures are separate from the local gate. The reproducible kernel measurements and environment are in [results.json](../benchmarks/results.json).

## COULD NOT CONFIRM · 2026-12-30

Independent DTA 116 compatibility, SAS range formats and deleted-row behavior, and peak memory or throughput on multi-GB archives remain unverified. Big-endian SAV input is rejected. Statistical output loses physical numeric widths and does not reconstruct unreferenced dictionaries.
