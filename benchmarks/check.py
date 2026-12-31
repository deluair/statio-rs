"""Interoperability, panel round trips and same-host in-process measurements."""

import csv
import gzip
import hashlib
import json
import os
import platform
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pyreadstat
import scipy
import statsmodels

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
    field = pa.field(
        "subdir", pa.int32(), metadata={"label": "Source directory", "labels": json.dumps(labels)}
    )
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
        pyreadstat.write_sav(
            table.to_pandas(),
            dest,
            compress=ext == "zsav",
            row_compress=ext == "sav",
            variable_value_labels={"subdir": labels},
        )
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


def sha(data):
    return hashlib.sha256(data).hexdigest()


def prepare():
    compressed = Path("data/ff49.csv.gz")
    raw = gzip.decompress(compressed.read_bytes())
    hashes = {"ff49.csv.gz": sha(compressed.read_bytes()), "ff49.csv": sha(raw)}
    assert hashes == {
        "ff49.csv.gz": "7669d89f280866be3adf11494b3d513ef830010a17d441eb26cf6433fa458817",
        "ff49.csv": "b33bf9a4eca813beae2462d85c132370d05588fb1cd495fec8c0e0e8a5021951",
    }
    reader = csv.reader(raw.decode().splitlines())
    header = next(reader)
    wide = np.array(list(reader), dtype="<f8")
    assert wide.shape == (6748, 50) and np.all(np.diff(wide[:, 0]) > 0)
    assert np.isfinite(wide).all()
    ipc = tmp / "wide-panel.arrow"
    convert(compressed, ipc, "--batch-size", "501")
    parsed = pa.ipc.open_file(str(ipc)).read_all()
    assert parsed.column_names == header
    np.testing.assert_array_equal(np.column_stack([c.to_numpy() for c in parsed]), wide)
    # Exercise tiled projected and unprojected scans with a real 50-column file.
    wide_dta = tmp / "wide-panel.dta"
    convert(ipc, wide_dta)
    for j, names in enumerate([header, ["date", "Oil", "Banks"]]):
        arrow = tmp / f"check-wide{j}.ipc"
        convert(wide_dta, arrow, "--columns", ",".join(reversed(names)))
        assert pa.ipc.open_file(str(arrow)).read_all().equals(parsed.select(names))
    labels = dict(enumerate(header[1:], 1))
    codes = pa.field(
        "industry",
        pa.float64(),
        metadata={"label": "French industry", "labels": json.dumps(labels)},
    )
    schema = pa.schema([("date", pa.float64()), codes, ("ret", pa.float64())])
    # Source order, with exactly one row per observed portfolio-day.
    expected = np.stack(
        [np.repeat(wide[:, 0], 49), np.tile(list(labels), len(wide)), wide[:, 1:].ravel()]
    )
    table = pa.table(list(expected), schema=schema)
    src = tmp / "panel.arrow"
    with pa.ipc.new_file(str(src), schema) as out:
        out.write_table(table, max_chunksize=32768)
    dta = tmp / "panel.dta"
    convert(src, dta, "--version", "114")
    # Verify the body is actually present in the complete labeled dataset.
    body = tmp / "panel.bin"
    packed = expected.T.tobytes()
    assert dta.read_bytes().count(packed) == 1
    body.write_bytes(packed)
    hashes.update(
        {
            "panel.dta": sha(dta.read_bytes()),
            "body": sha(packed),
            "column_major": sha(expected.tobytes()),
        }
    )
    for suffix in ("dta", "zsav", "sav", "sas7bdat", "119.dta", "118.dta"):
        path = tmp / ("panel." + suffix)
        if path != dta:
            convert(src, path, *(["--version", suffix[:3]] if suffix.endswith(".dta") else []))
        pqpath = tmp / (suffix + ".panel.parquet")
        args = ["--catalog", path.with_suffix(".sas7bcat")] if suffix == "sas7bdat" else []
        convert(path, pqpath, "--batch-size", "31001", *args)
        projected = tmp / (suffix + ".panel.ipc")
        convert(pqpath, projected, "--columns", "ret,industry")
        got = pa.ipc.open_file(str(projected)).read_all()
        assert got.to_pandas().to_numpy().T.tobytes() == expected[1:].tobytes(), suffix
        field = got.schema.field("industry")
        assert json.loads(field.metadata[b"labels"]) == json.loads(json.dumps(labels)), suffix
        assert field.metadata[b"label"] == b"French industry"

    def extreme(i):
        return [int(expected[0, i]), labels[int(expected[1, i])], expected[2, i]]

    stats = {
        "dates": len(wide),
        "rows": table.num_rows,
        "industries": len(labels),
        "min": extreme(expected[2].argmin()),
        "max": extreme(expected[2].argmax()),
        "return_sum": expected[2].sum(),
        "returns": {
            header[j]: {
                "mean": wide[:, j].mean(),
                "sd": wide[:, j].std(ddof=1),
                "min": wide[:, j].min(),
                "max": wide[:, j].max(),
            }
            for j in range(1, 50)
        },
    }
    return body, dta, expected, hashes, stats


def native(argv, path):
    output = tmp / "last.bin"
    lines = subprocess.check_output([*argv, path, output], text=True).splitlines()
    return list(map(int, lines)), np.fromfile(output, dtype="<f8").reshape(3, -1)


def timed(fn, extract=lambda x: x):
    for _ in range(3):
        fn()
    samples = []
    for _ in range(9):
        value = None
        t = time.perf_counter_ns()
        value = fn()
        samples.append(time.perf_counter_ns() - t)
    return samples, extract(value)


def summary(results, expected):
    rust = statistics.median(results["rust"][0])
    out = {}
    for engine, (samples, values) in results.items():
        assert len(samples) == 9 and min(samples) > 0
        assert values.shape == expected.shape
        diff = np.abs(values - expected).max()
        digest = sha(values.tobytes())
        assert diff <= 1e-10 and digest == sha(expected.tobytes()), engine
        median = statistics.median(samples)
        out[engine] = {
            "samples_ns": samples,
            "median_ms": median / 1e6,
            "speedup": median / rust,
            "max_abs_diff": diff,
            "sha256": digest,
            "return_sum": values[2].sum(),
            "sum_diff": abs(values[2].sum() - expected[2].sum()),
        }
        print(engine, median / 1e6, median / rust, diff)
    return out


def version(*cmd):
    return subprocess.check_output(cmd, text=True).splitlines()[0]


def diagnostics():
    """Independent robust SE checks, including explicit small cluster hat blocks."""
    from statsmodels.regression.linear_model import OLS

    wide = pd.read_csv("data/ff49.csv.gz")
    groups = wide.date.to_numpy() // 100
    x = np.column_stack([np.ones(len(wide)), wide.Oil, wide.Chips])
    y = wide.Banks.to_numpy()
    df = wide[["Banks", "Oil", "Chips"]].assign(month=groups)
    path = tmp / "model.csv"
    df.to_csv(path, index=False)
    cmd = [
        release / "statio",
        "ols",
        path,
        "Banks",
        "Oil,Chips",
        "--cluster",
        "month",
        "--hac",
        "5",
        "--bootstrap",
        "12",
        "--seed",
        "17",
    ]
    actual = json.loads(subprocess.check_output(cmd))
    assert actual == json.loads(subprocess.check_output(cmd))
    assert min(actual["se"]["pairs"]) > 0
    model = OLS(y, x).fit()
    reference = {
        k: model.get_robustcov_results(cov_type=k).bse for k in ("HC0", "HC1", "HC2", "HC3")
    }
    reference["HAC"] = model.get_robustcov_results(
        cov_type="HAC", maxlags=5, use_correction=False
    ).bse
    reference["CRV1"] = model.get_robustcov_results(cov_type="cluster", groups=groups).bse
    inv = np.linalg.pinv(x)
    sums = np.zeros((2, 3))
    for g in np.unique(groups):
        rows = groups == g
        residual = np.eye(rows.sum()) - x[rows] @ inv[:, rows]
        d, q = np.linalg.eigh(residual)
        for j, exp in enumerate([-0.5, -1.0]):
            adjusted = q @ (d**exp * (q.T @ model.resid[rows]))
            sums[j] += (inv[:, rows] @ adjusted) ** 2
    count = len(np.unique(groups))
    reference["CRV2"] = np.sqrt(sums[0])
    reference["CRV3"] = np.sqrt(sums[1] * ((count - 1) / count))
    errors = {k: np.max(np.abs(actual["se"][k] - v)) for k, v in reference.items()}
    errors["coefficients"] = np.max(np.abs(actual["coefficients"] - model.params))
    assert all(err <= 1e-10 for err in errors.values()), errors
    assert actual["rank"] == 3 and actual["clusters"] == count
    return {"fit": actual, "max_abs_diff": errors}


def edge_cases():
    def reject(src, dest, *flags):
        assert (
            subprocess.run(
                [release / "statio", src, dest, *flags], check=False, capture_output=True
            ).returncode
            != 0
        )
        assert not dest.exists()

    src = tmp / "edge.csv"
    src.write_text(
        'id,amount,desc\r\n001,NA,"hello,\nworld"\r\n002,.a,José\n003,NaN,"a""b"\n004,2.5,plain\n'
    )
    expected = {
        "id": ["001", "002", "003", "004"],
        "desc": ["hello,\nworld", "José", 'a"b', "plain"],
    }
    dest = tmp / "edge.arrow"
    convert(src, dest, "--batch-size", "1")
    tab = pa.ipc.open_file(str(dest)).read_all()
    assert tab.select(["id", "desc"]).to_pydict() == expected
    assert tab["amount"].null_count == 2
    assert tab["amount"].to_numpy().view("uint64")[1] == 0x7FF8535441540061
    for flags in (["--batch-size", "0"], ["--columns", "id,id"], ["--columns", "bad"]):
        reject(src, tmp / "bad.ipc", *flags)
    reject(dest, tmp / "tagged.sav")
    for suffix in ("json", "jsonl"):
        objects = [{"x": 1}, {"late": "ok", "x": None}, {"x": "NaN"}, {"x": 4}]
        path = tmp / ("edge." + suffix)
        path.write_text(
            json.dumps(objects) if suffix == "json" else "\n".join(map(json.dumps, objects))
        )
        pq_path = tmp / (suffix + ".parquet")
        convert(path, pq_path, "--batch-size", "2")
        assert pq.read_table(pq_path).to_pydict() == {
            "x": [1.0, None, None, 4.0],
            "late": [None, "ok", None, None],
        }
    for invalid in ['{"x":1,"x":2}', '[{"x":[1]}]', '[{"x":false},']:
        path.write_text(invalid)
        reject(path, tmp / "bad.arrow")
    rank = tmp / "rank.csv"
    rank.write_text("y,x,z\n1,0,0\n3,1,2\n5,2,4\n7,3,6\n.,4,8\n.a,5,10\n")
    fit = json.loads(subprocess.check_output([release / "statio", "ols", rank, "y", "x,z"]))
    assert fit["rank"] == 2 and fit["rank_deficient"] and fit["dropped"] == 2
    np.testing.assert_allclose(fit["coefficients"], [1, 0.4, 0.8], atol=1e-12, rtol=0)
    # Highly compressible text forces compressed subheaders. Independent
    # readers must see both UTF-8 and missing numeric values.
    for codec, signature in [("rle", b"SASYZCRL"), ("rdc", b"SASYZCR2")]:
        path = tmp / (codec + ".sas7bdat")
        strings = ["X" * 200 + "é", "ab" * 101, "end"] * 1000
        sample = pa.table({"longtext": strings, "n": [1.0, None, 2.0] * 1000})
        ipc = tmp / (codec + ".arrow")
        with pa.ipc.new_file(str(ipc), sample.schema) as out:
            out.write_table(sample)
        convert(ipc, path, "--sas-compression", codec)
        assert signature in path.read_bytes() and path.stat().st_size < len(strings) * 210
        checked = tmp / (codec + ".parquet")
        convert(path, checked, "--batch-size", "33")
        assert pq.read_table(checked).equals(sample)
        df, _ = pyreadstat.read_sas7bdat(path)
        assert df.equals(sample.to_pandas()), codec
    # Mixed strL values must retain per-cell discriminators and NUL bytes.
    mixed = pa.field("payload", pa.binary(), metadata={"stata.strl": "mixed"})
    values = [b"\x81\x00\xff", b"\x82" + "José".encode(), b"\x82", b"\x81"]
    data = pa.table([values], schema=pa.schema([mixed]))
    source = tmp / "mixed.ipc"
    with pa.ipc.new_file(str(source), data.schema) as out:
        out.write_table(data)
    for release_id in ("117", "118", "119"):
        blob = tmp / ("mixed." + release_id + ".dta")
        decoded = tmp / ("mixed." + release_id + ".parquet")
        convert(source, blob, "--version", release_id)
        convert(blob, decoded, "--batch-size", "1")
        assert pq.read_table(decoded).equals(data)
        original = blob.read_bytes()
        assert (
            subprocess.run(
                [release / "statio", source, blob], check=False, capture_output=True
            ).returncode
            != 0
        )
        assert original == blob.read_bytes()
    reject(tmp / "wide.arrow", tmp / "narrow.dta", "--version", "118")
    # The same tagged keys use different wire encodings across systems.
    labels = {".a": "Unknown", ".z": "Refused", ".": "Missing", "1": "Yes"}
    field = pa.field("code", pa.float64(), metadata={"labels": json.dumps(labels)})
    schema = pa.schema([field])
    tagged = tmp / "tag-labels.arrow"
    with pa.ipc.new_file(str(tagged), schema) as out:
        out.write_table(pa.table([[1.0, None]], schema=schema))
    tagged_dta = tmp / "tag-labels.dta"
    convert(tagged, tagged_dta)
    tagged_sas = tmp / "tag-labels.sas7bdat"
    convert(tagged_dta, tagged_sas)
    checked = tmp / "tag-labels.parquet"
    convert(tagged_sas, checked, "--catalog", tagged_sas.with_suffix(".sas7bcat"))
    saved = json.loads(pq.read_schema(checked).field("code").metadata[b"labels"])
    assert {k.lower(): v for k, v in saved.items()} == labels
    print("Text, rejection, rank and compressed SAS checks passed")


def benchmark():
    regression = diagnostics()
    body, dta, expected, hashes, stats = prepare()
    assert sys.byteorder == "little"
    binary = [release / "statio-bench"]
    raw = np.fromfile(body, dtype="<f8").reshape(-1, 3)
    out = np.empty_like(expected)
    scratch = np.empty_like(raw)

    def numpy_decode():
        np.copyto(out, raw.T)
        if not np.abs(raw, out=scratch).max() < 2.0**1023:
            raise ValueError("exceptional number")
        return out

    kernel = {
        "rust": native(binary, body),
        "clang": native([tmp / "reference"], body),
        "numpy": timed(numpy_decode),
    }
    frame = lambda x: np.ascontiguousarray(x.to_numpy().T)
    full = {
        "rust": native(binary, dta),
        "pandas": timed(lambda: pd.read_stata(dta, convert_categoricals=False), frame),
        "pyreadstat": timed(lambda: pyreadstat.read_dta(dta), lambda x: frame(x[0])),
    }
    versions = {
        "statsmodels": statsmodels.__version__,
        "python": platform.python_version(),
        "numpy": np.__version__,
        "pandas": pd.__version__,
        "scipy": scipy.__version__,
        "pyarrow": pa.__version__,
        "pyreadstat": pyreadstat.__version__,
        "clang": version("clang", "--version"),
        "rustc": version("rustc", "-V"),
    }
    if shutil.which("Rscript"):
        r = ["Rscript", "--vanilla", "benchmarks/reference.R"]
        kernel["R"] = native(r, body)
        full["R foreign"] = native(r, dta)
        versions["R"] = version("Rscript", "--version")
        versions["foreign"] = version(
            "Rscript", "-e", 'cat(as.character(packageVersion("foreign")))'
        )
    host = {
        "platform": platform.platform(),
        "machine": platform.machine(),
        "logical_cpus": os.cpu_count(),
    }
    if sys.platform == "darwin":
        host.update(
            cpu=version("sysctl", "-n", "machdep.cpu.brand_string"),
            memory_bytes=int(version("sysctl", "-n", "hw.memsize")),
        )
    else:
        host.update(cpu=platform.processor() or platform.machine())
    measurements = {"Dense decode": summary(kernel, expected), "DTA 114": summary(full, expected)}
    for suffix, label, reader in [
        ("119.dta", "DTA 119", pyreadstat.read_dta),
        ("sas7bdat", "SAS7BDAT", pyreadstat.read_sas7bdat),
        ("sav", "SAV", pyreadstat.read_sav),
        ("zsav", "ZSAV", pyreadstat.read_sav),
    ]:
        path = tmp / ("panel." + suffix)
        hashes[path.name] = sha(path.read_bytes())
        print(label)
        comparisons = {
            "rust": native(binary, path),
            "pyreadstat": timed(
                lambda reader=reader, path=path: reader(path), lambda x: frame(x[0])
            ),
        }
        if label == "DTA 119":
            comparisons["pandas"] = timed(
                lambda path=path: pd.read_stata(path, convert_categoricals=False), frame
            )
        measurements[label] = summary(comparisons, expected)
    for path, label, fn in [
        (tmp / "panel.arrow", "IPC", lambda p: pa.ipc.open_file(pa.memory_map(str(p))).read_all()),
        (
            tmp / "119.dta.panel.parquet",
            "Zstd Parquet",
            lambda p: pq.read_table(p, memory_map=True),
        ),
    ]:
        print(label)
        hashes[path.name] = sha(path.read_bytes())
        measurements[label] = summary(
            {
                "rust": native(binary, path),
                "pyarrow": timed(
                    lambda fn=fn, path=path: fn(path),
                    lambda tab: np.stack([c.to_numpy() for c in tab]),
                ),
            },
            expected,
        )
    result = {
        "host": host,
        "versions": versions,
        "c_flags": os.environ["C_BENCH_FLAGS"],
        "rustflags": os.environ["RUSTFLAGS"],
        "runs": 9,
        "warmups": 3,
        "sha256": hashes,
        "panel": stats,
        "regression": regression,
        "kernel": "DTA little-endian double rows to three contiguous columns plus range check",
        "read": "Warm open + materialize all columns, raw codes, no external catalogs",
        "measurements": measurements,
    }
    return result


def report(result):
    panel = result["panel"]
    rows = [
        (
            f"All {panel['rows']:,} returns from {panel['dates']:,} dates and {panel['industries']} industries enter the benchmark. "
            "Each observation appears once. Means are arithmetic daily returns. Standard deviations use the sample denominator."
        ),
        "",
        "| Industry | Mean | Std. dev. | Minimum | Maximum |",
        "|---|---:|---:|---:|---:|",
    ]
    for key in ["Banks", "Oil", "Chips", "FabPr", "Gold"]:
        a = panel["returns"][key]
        rows.append(
            f"| {key} | {a['mean']:.4%} | {a['sd']:.4%} | {a['min']:.2%} | {a['max']:.2%} |"
        )
    low, high = panel["min"], panel["max"]

    def iso(day):
        return time.strftime("%Y-%m-%d", time.strptime(str(day), "%Y%m%d"))

    fit = result["regression"]["fit"]
    err = max(result["regression"]["max_abs_diff"].values())
    rows += [
        "",
        (
            f"The smallest observation was {low[2]:.2%} for {low[1]} on {iso(low[0])}. "
            f"The largest was {high[2]:.2%} for {high[1]} on {iso(high[0])}."
        ),
        "",
        (
            f"In a descriptive regression of Banks on Oil and Chips with an intercept, R² was {fit['r2']:.4f}. "
            f"Standard errors clustered by calendar month use {fit['clusters']} clusters. "
            f"The largest absolute difference from independent coefficient and standard error checks was {err:.3g}."
        ),
        "",
        "| Term | Estimate | HC3 SE | HAC(5) SE | CRV1 SE |",
        "|---|---:|---:|---:|---:|",
    ]
    for i, term in enumerate(["Intercept", *fit["regressors"]]):
        se = fit["se"]
        rows.append(
            f"| {term} | {fit['coefficients'][i]:.8f} | {se['HC3'][i]:.8f} | "
            f"{se['HAC'][i]:.8f} | {se['CRV1'][i]:.8f} |"
        )
    rows += [
        "",
        "### Same-host results",
        "",
        (
            f"{result['host']['cpu']}, {result['host']['logical_cpus']} logical CPUs. "
            f"{result['runs']} measured calls per engine after {result['warmups']} warmups. "
            "A ratio above 1 means Rust took less time. Each row compares with Rust on the same task."
        ),
        "",
        "| Task | Engine | Median ms | Engine / Rust | Max absolute error |",
        "|---|---|---:|---:|---:|",
    ]
    for task, engines in result["measurements"].items():
        for engine, values in engines.items():
            engine = {"clang": "Clang", "rust": "Rust", "numpy": "NumPy", "pyarrow": "PyArrow"}.get(
                engine, engine
            )
            rows.append(
                f"| {task} | {engine} | {values['median_ms']:.6f} | "
                f"{values['speedup']:.2f}× | {values['max_abs_diff']:.2g} |"
            )
    return "\n".join(rows)


def publish(result):
    snapshot = Path("benchmarks/results.json")
    readme = Path("README.md")
    start, end = "<!-- results:start -->", "<!-- results:end -->"
    before, rest = readme.read_text().split(start)
    current, after = rest.split(end)
    if "--refresh" in sys.argv:
        snapshot.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
        readme.write_text(before + start + "\n" + report(result) + "\n" + end + after)
    else:
        recorded = json.loads(snapshot.read_text())
        assert current.strip() == report(recorded), "stale README, run scripts/verify.sh --refresh"
        assert recorded["panel"]["rows"] == result["panel"]["rows"]
        for key in ("ff49.csv.gz", "ff49.csv", "body", "column_major"):
            assert recorded["sha256"][key] == result["sha256"][key]
        assert recorded["measurements"].keys() == result["measurements"].keys()
        assert max(recorded["regression"]["max_abs_diff"].values()) <= 1e-10
        for task in recorded["measurements"].values():
            for row in task.values():
                assert row["sha256"] == result["sha256"]["column_major"]
                assert len(row["samples_ns"]) == 9
                assert row["median_ms"] == statistics.median(row["samples_ns"]) / 1e6
                assert row["speedup"] == statistics.median(row["samples_ns"]) / statistics.median(
                    task["rust"]["samples_ns"]
                )
                assert row["max_abs_diff"] == row["sum_diff"] == 0
        print("Recorded data hashes and README agree with the verified snapshot")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("verification requires Python assertions")
    parity()
    edge_cases()
    publish(benchmark())
