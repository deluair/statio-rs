"""Check statistical round trips and time the export width kernel in process."""
import hashlib
import json
import platform
import statistics
import subprocess
import sys
import time
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pyreadstat
import scipy
from scipy.sparse import csr_matrix

tmp = Path(sys.argv[1])
vendor = Path("crates/statio-core/vendor/readstat")
paths = sorted(vendor.rglob("*.c"))
release = Path("target/release")


def convert(src, dst, *args):
    subprocess.run([release / "statio", src, dst, *args], check=True)


def parity():
    # Real file inventory with exact line counts and directory labels.
    files = [p.name for p in paths]
    lines = [len(p.read_bytes().splitlines()) for p in paths]
    groups = [int(p.parent != vendor) for p in paths]
    labels = {0: vendor.name, 1: "sas"}
    field = pa.field("subdir", pa.int32(), metadata={
        "label": "Source directory", "labels": json.dumps(labels)})
    schema = pa.schema([("filename", pa.string()), ("lines", pa.int64()), field])
    table = pa.table([files, lines, groups], schema=schema)
    src = tmp / "inventory.arrow"
    with pa.ipc.new_file(str(src), schema) as out:
        out.write_table(table, max_chunksize=3)
    packed = tmp / "inventory.parquet"
    convert(src, packed, "--batch-size", "2")
    meta = pq.ParquetFile(packed).metadata
    assert meta.num_row_groups > 1
    assert meta.row_group(0).column(0).compression == "ZSTD"
    assert pq.read_table(packed).equals(table, check_metadata=True)
    for suffix in ["sav", "zsav", "sas7bdat", *[f"{v}.dta" for v in range(113, 120)]]:
        dest = tmp / ("inventory." + suffix)
        version = suffix.split(".")[0] if suffix.endswith(".dta") else None
        convert(packed, dest, *(["--version", version] if version else []))
        cat = dest.with_suffix(".sas7bcat")
        args = ["--catalog", cat] if suffix == "sas7bdat" else []
        out = tmp / (suffix + ".arrow")
        convert(dest, out, "--batch-size", "3", "--columns", "filename,subdir", *args)
        back = pa.ipc.open_file(str(out)).read_all()
        assert back.to_pydict() == {"filename": files, "subdir": groups}, suffix
        attrs = back.schema.field("subdir").metadata
        assert attrs[b"label"] == b"Source directory"
        assert json.loads(attrs[b"labels"]) == json.loads(json.dumps(labels))
        if version == "116":
            continue
        if version:
            df, info = pyreadstat.read_dta(dest)
        elif args:
            df, _ = pyreadstat.read_sas7bdat(dest)
            _, info = pyreadstat.read_sas7bdat(dest, catalog_file=cat)
        else:
            df, info = pyreadstat.read_sav(dest)
        assert df.to_dict("list") == table.to_pydict(), suffix
        assert info.variable_value_labels["subdir"] == labels, suffix
        assert info.column_names_to_labels["subdir"] == "Source directory"
    # Independent bytecode and deflate encoders exercise both SPSS read paths.
    for ext in ("sav", "zsav"):
        dest = tmp / ("compressed." + ext)
        pyreadstat.write_sav(table.to_pandas(), dest, compress=ext == "zsav",
                             row_compress=ext == "sav", variable_value_labels={"subdir": labels})
        out = tmp / (ext + ".parquet")
        convert(dest, out, "--batch-size", "3")
        assert pq.read_table(out).to_pydict() == table.to_pydict()

    # Put a real line count across the 16-bit signed column boundary.
    wide = pa.table({f"lines{i}": [lines[i % len(lines)]] for i in range(32768)})
    with pa.ipc.new_file(str(tmp / "wide.arrow"), wide.schema) as out:
        out.write_table(wide)
    convert(tmp / "wide.arrow", tmp / "wide.dta", "--version", "119")
    convert(tmp / "wide.dta", tmp / "wide.ipc", "--columns", "lines32767")
    result = pa.ipc.open_file(str(tmp / "wide.ipc")).read_all()
    assert result.to_pydict() == wide.select(["lines32767"]).to_pydict()
    print("Statistical values, projection, metadata and Zstd parity passed")


def native(binary, path):
    rows = subprocess.check_output([binary, path], text=True).splitlines()
    return [tuple(map(int, row.split())) for row in rows]


def timed(fn):
    for _ in range(4):
        fn()
    runs = []
    for _ in range(11):
        t = time.perf_counter_ns()
        value = fn()
        runs.append((time.perf_counter_ns() - t, int(value)))
    return runs


def benchmark():
    # Reuse real line lengths to scale the offset vector without changing its distribution.
    corpus = [line for p in paths for line in p.read_bytes().splitlines()]
    widths = np.tile(np.array(list(map(len, corpus)), dtype=np.int32), 256)
    offsets = np.empty(len(widths) + 1, dtype=np.int32)
    offsets[0] = 0
    widths.cumsum(out=offsets[1:])
    path = tmp / "offsets"
    offsets.tofile(path)
    # CSR row pointers use the same offset representation as Arrow UTF-8.
    # One stored entry per byte. Only indptr is accessed by getnnz(axis=1).
    n = int(offsets[-1])
    data = np.broadcast_to(np.uint8(1), n)
    indices = np.broadcast_to(np.int32(0), n)
    csr = csr_matrix((data, indices, offsets), shape=(len(widths), 1))
    runs = {
        "rust": native(release / "statio-bench", path),
        "clang": native(tmp / "reference", path),
        "numpy": timed(lambda: np.diff(offsets).max()),
        "scipy_csr": timed(lambda: csr.getnnz(axis=1).max()),
    }
    expected = max(map(len, corpus))
    for name, pairs in runs.items():
        assert len(pairs) == 11 and all(t > 0 and x == expected for t, x in pairs), name
    medians = {k: statistics.median(t for t, _ in v) for k, v in runs.items()}
    result = {
        "kernel": "maximum adjacent difference of Arrow UTF-8 i32 offsets",
        "corpus": "vendored ReadStat C source line lengths repeated 256 times",
        "offsets_sha256": hashlib.sha256(offsets).hexdigest(),
        "rows": len(widths), "warmup": 4, "runs": 11,
        "platform": platform.platform(),
        "cpu": subprocess.check_output(["sysctl", "-n", "machdep.cpu.brand_string"], text=True).strip()
        if sys.platform == "darwin" else platform.processor() or platform.machine(),
        "rustc": subprocess.check_output(["rustc", "-V"], text=True).strip(),
        "clang": subprocess.check_output(["clang", "--version"], text=True).splitlines()[0],
        "c_flags": "-std=c11 -O3", "python": platform.python_version(),
        "numpy": np.__version__, "scipy": scipy.__version__,
        "pyarrow": pa.__version__, "pyreadstat": pyreadstat.__version__,
        "checksum_bytes": {k: v[0][1] for k, v in runs.items()},
        "samples_ns": {k: [t for t, _ in v] for k, v in runs.items()},
        "median_ns": medians,
        "speedup": {k: v / medians["rust"] for k, v in medians.items() if k != "rust"},
    }
    Path("benchmarks/results.json").write_text(json.dumps(result, indent=2) + "\n")
    print(medians, result["speedup"])


parity()
benchmark()
