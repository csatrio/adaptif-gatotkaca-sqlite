#!/usr/bin/env bash
# Standalone check of adaptif-gatotkaca-sqlite: the SQLite engine.
# It copies this repo alone (it has no sibling dependency) to a fresh scratch directory OUTSIDE the ~/rust-dev tree (so no relative path can reach
# the main repo `adaptif-gatotkaca` or any other checkout), then checks and builds there:
#   1. manifest scan: path dependencies only to the declared closure, no git/registry dependency;
#   2. stray-reference scan of the copied sources, manifests, scripts, tests and docs (`adaptif-gatotkaca/`,
#      `../adaptif-gatotkaca` not followed by `-`, `/Users/`), with an explicit allow-list (STRAY_ALLOW below);
#   3. `cargo metadata` guard: it must succeed, and no `adaptif-gatotkaca-*` package may come from outside the closure
#      (the only crates.io ones allowed are named in EXTERNAL_OK);
#   4. `cargo check` of the library alone, with no features and with all: beside the tests, their features of a shared
#      dependency would hide one the library's own manifest lacks;
#   5. `cargo fmt --check`, `cargo build`, `cargo clippy -- -D warnings`, `cargo test`, for the workspace, all targets.
# Usage: [STANDALONE_CHECK_ONLY=1] scripts/standalone-check.sh [--keep]
#   STANDALONE_CHECK_ONLY=1  stop after 1 to 4 and `cargo check --workspace --all-targets`
#   STANDALONE_TMP=dir       parent of the scratch directory (default $HOME/standalone-check-scratch; must not be below a directory that holds the
#                            main repo; keep it on a large volume). The scratch path is printed; it is removed on success and
#                            kept on failure (or with --keep).
#   CARGO_TARGET_DIR         reuse a target directory (default: inside the scratch directory)
set -euo pipefail

REPO=adaptif-gatotkaca-sqlite
CLOSURE=()                                                                                                                      # sibling repositories this repo declares a dependency on
EXTERNAL_OK="adaptif-gatotkaca-utils adaptif-gatotkaca-arc adaptif-gatotkaca-threadpool-interface adaptif-gatotkaca-threadpool" # crates.io packages named adaptif-gatotkaca-* that may appear in the graph
# Stray-reference allow-list: "file|extended regex" pairs (file relative to the repo root, regex matched against the hit line).
TESTS="adaptif-gatotkaca-sqlite-tests" # the workspace's other member
STRAY_ALLOW=('README.md|\.\./adaptif-gatotkaca')

here="$(cd "$(dirname "$0")/.." && pwd)"
parent="$(dirname "$here")"
keep=0
for a in "$@"; do [ "$a" = "--keep" ] && keep=1; done

tmp_parent="${STANDALONE_TMP:-$HOME/standalone-check-scratch}"
mkdir -p "$tmp_parent"
scratch="$(mktemp -d "${tmp_parent%/}/standalone.XXXXXX")"
scratch="$(cd "$scratch" && pwd -P)"
echo "standalone scratch: $scratch"
ok=0
cleanup() {
    # BRANCH: removed only after a full pass and without --keep; otherwise kept for inspection
    if [ "$ok" = 1 ] && [ "$keep" = 0 ]; then rm -rf "$scratch"; else echo "scratch kept: $scratch" >&2; fi
}
trap cleanup EXIT
fail() {
    echo "standalone check FAILED: $*" >&2
    exit 1
}

# The scratch directory must not sit below any directory that holds the main repo.
d="$scratch"
while [ "$d" != "/" ]; do
    [ ! -e "$d/adaptif-gatotkaca" ] || fail "scratch is below $d, which holds the main repo (set STANDALONE_TMP elsewhere)"
    d="$(dirname "$d")"
done

# Copy this repo and its closure (tar: present everywhere, unlike rsync).
for d in "$REPO" ${CLOSURE[@]+"${CLOSURE[@]}"}; do
    [ -d "$parent/$d" ] || fail "missing sibling: $parent/$d"
    mkdir -p "$scratch/$d"
    (cd "$parent/$d" && tar --exclude=target --exclude=.git -cf - .) | (cd "$scratch/$d" && tar -xf -)
done
# the scratch parent holds exactly the closure
want="$(printf '%s\n' "$REPO" ${CLOSURE[@]+"${CLOSURE[@]}"} | sort | tr '\n' ' ')"
# shellcheck disable=SC2012  # the entries are repository directory names: plain names, no spaces or newlines
have="$(ls "$scratch" | sort | tr '\n' ' ')"
[ "$have" = "$want" ] || fail "unexpected content in $scratch: $have (wanted $want)"

# ---- 1. manifests: path dependencies only into the closure, no git/registry dependency
scan_manifests() {
    local f v rest first c found resolved bad=0
    while IFS= read -r f; do
        if grep -nE '^[[:space:]]*(git|registry|index)[[:space:]]*=|\{[^}]*[[:space:]](git|registry)[[:space:]]*=' "$f"; then
            echo "$f: git or registry dependency" >&2
            bad=1
        fi
        while IFS= read -r v; do
            [ -n "$v" ] || continue
            # BRANCH: a path that resolves inside this repo is not a sibling
            resolved="$(cd "$(dirname "$f")" 2>/dev/null && cd "$v" 2>/dev/null && pwd -P)" || resolved=""
            case "$resolved/" in "$(pwd -P)"/*) continue ;; esac
            case "$v" in
                ..) continue ;; # a fuzz crate pointing at its parent crate
                ../*) ;;
                *) continue ;; # inside this repo
            esac
            rest="$v"
            while [ "${rest#../}" != "$rest" ]; do rest="${rest#../}"; done
            first="${rest%%/*}"
            found=0
            for c in ${CLOSURE[@]+"${CLOSURE[@]}"}; do [ "$first" = "$c" ] && found=1; done
            if [ "$found" = 0 ]; then
                echo "$f: path outside the closure: $v" >&2
                bad=1
            fi
        done < <(grep -oE 'path[[:space:]]*=[[:space:]]*"[^"]*"' "$f" | sed -E 's/^[^"]*"//; s/"$//')
    done < <(find . -name Cargo.toml -not -path '*/target/*')
    [ "$bad" = 0 ] || fail "manifest scan"
}

# ---- 2. stray references to the main repo or to this machine
STRAY_RE='adaptif-gatotkaca/|\.\./adaptif-gatotkaca([^-]|$)|/Users/'
scan_stray() { # $1 = directory name inside the scratch parent; the allow-list applies to $REPO only
    local dir="$1" hits line file text pair afile apat allowed bad=0
    hits="$(
        cd "$scratch/$dir" || exit 2
        grep -rInE "$STRAY_RE" . --exclude-dir=target --exclude-dir=.git \
            --exclude=Cargo.lock --exclude=standalone-check.sh || [ "$?" -eq 1 ] # 1: nothing found
    )"
    [ -n "$hits" ] || return 0
    while IFS= read -r line; do
        file="${line%%:*}"
        file="${file#./}"
        text="${line#*:}"
        text="${text#*:}"
        allowed=0
        if [ "$dir" = "$REPO" ]; then
            for pair in ${STRAY_ALLOW[@]+"${STRAY_ALLOW[@]}"}; do
                afile="${pair%%|*}"
                apat="${pair#*|}"
                if [ "$file" = "$afile" ] && [[ "$text" =~ $apat ]]; then allowed=1; fi
            done
        fi
        if [ "$allowed" = 0 ]; then
            echo "stray reference in $dir: $line" >&2
            bad=1
        fi
    done <<<"$hits"
    [ "$bad" = 0 ] || fail "stray reference to the main repo or to this machine"
}

# ---- 3. dependency graph: metadata must succeed; no adaptif-gatotkaca-* package from outside the closure
check_metadata() {
    local meta="$scratch/metadata.json" closure_names="$REPO" c bad
    for c in ${CLOSURE[@]+"${CLOSURE[@]}"}; do closure_names="$closure_names $c"; done
    cargo metadata --format-version 1 >"$meta" || fail "cargo metadata failed"
    bad="$(jq -r --arg scratch "$scratch" --arg closure "$closure_names" --arg external "$EXTERNAL_OK" --arg tests "$TESTS" '
        ($closure | split(" ") | map(select(. != ""))) as $closure
        | ($external | split(" ") | map(select(. != ""))) as $external
        | .packages[] | . as $p
        | (.name == "adaptif-gatotkaca" or (.name | startswith("adaptif-gatotkaca-"))) as $ours
        | if .source == null then
            # a path package: it must live inside one repo of the closure
            if (any($closure[]; . as $c | ($p.manifest_path | startswith($scratch + "/" + $c + "/"))) | not) then
                "path package \(.name) outside the closure: \(.manifest_path)"
            elif $ours and (([$closure[], $tests] | index($p.name)) == null) then
                "unexpected path package \(.name) at \(.manifest_path)"
            else empty end
          elif $ours and (($external | index($p.name)) == null) then
            "\(.name) \(.version) comes from \(.source) but is not an allowed crates.io package"
          elif $ours and ((.source | startswith("registry+https://github.com/rust-lang/crates.io-index") or startswith("sparse+https://index.crates.io")) | not) then
            "\(.name) comes from a non-crates.io source: \(.source)"
          else empty end
        ' "$meta")" || fail "dependency graph (jq failed)"
    if [ -n "$bad" ]; then
        printf '  %s\n' "$bad" >&2
        fail "dependency graph"
    fi
}

export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$scratch/target}"
cd "$scratch/$REPO"
scan_manifests
for d in "$REPO" ${CLOSURE[@]+"${CLOSURE[@]}"}; do scan_stray "$d"; done
check_metadata
cargo check -p "$REPO"
cargo check -p "$REPO" --all-features

if [ -n "${STANDALONE_CHECK_ONLY:-}" ]; then
    cargo check --workspace --all-targets
else
    cargo fmt --all --check
    cargo build --workspace --all-targets
    cargo clippy --workspace --all-targets -- -D warnings
    cargo test --workspace
fi
ok=1
echo "standalone check passed: $REPO"
