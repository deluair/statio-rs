#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if compgen -G '.github/workflows/*.y*ml' >/dev/null || git ls-files '.github/workflows/*.y*ml' | grep -q .; then
    echo 'Hosted workflows forbidden' >&2
    exit 1
fi
if git ls-files | grep -E '(^|/)(\.(prompt\.txt|events\.jsonl|last\.md|status|runner\.sh|run\.log)|.*\.DONE)$'; then
    echo 'Tracked runner artifact' >&2
    exit 1
fi
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --release --locked
cargo build --release --locked --bins
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
clang -std=c11 -O3 -Wall -Wextra -Werror benchmarks/reference.c -o "$tmp/reference"
export UV_CACHE_DIR="${UV_CACHE_DIR:-$PWD/target/uv-cache}"
uv run --no-project --python 3.12 --with pyreadstat --with scipy --with pyarrow --with pandas python benchmarks/check.py "$tmp"
