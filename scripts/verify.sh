#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if compgen -G '.github/workflows/*.y*ml' >/dev/null || git ls-files '.github/workflows/*.y*ml' | grep -q .; then
    echo 'Hosted workflows forbidden' >&2
    exit 1
fi
if git ls-files | grep -E '(^|/)(\.(prompt\.txt|events\.jsonl|last\.md|status|runner\.sh|run\.log)|.*\.(DONE|log|dta)$|target/|__pycache__/|.*\.pyc$)'; then
    echo 'Tracked runner artifact' >&2
    exit 1
fi
export RUSTFLAGS="-C target-cpu=native"
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --release --locked
cargo build --release --locked --bins
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
case "$(uname -m)" in
    arm64|aarch64) cpu=-mcpu=native ;;
    *) cpu=-march=native ;;
esac
export C_BENCH_FLAGS="-std=c11 -O3 $cpu"
clang -std=c11 -O3 "$cpu" -Wall -Wextra -Werror benchmarks/reference.c -o "$tmp/reference"
python=/tmp/sota-venv/bin/python
if [[ ! -x "$python" ]]; then python=python3; fi
uv run --no-project --python "$python" --with pyreadstat --with scipy --with pyarrow --with pandas --with statsmodels python benchmarks/check.py "$tmp" "$@"
