set shell := ["bash", "-euo", "pipefail", "-c"]

# List the recipes.
default:
    @just --list

# Format everything.
fmt: fmt-rust fmt-shell

# Format one file, after an edit: a Rust file with rustfmt, a shell script with shfmt, as `fmt` does.
format-file file:
    @scripts/format_hook.sh "{{ file }}"

# Format check and lint. Writes nothing.
check: check-contracts check-no-tests check-modules check-rust check-shell

# Tests.
test: test-rust

# Build.
build: build-rust

# The quick gate: run before declaring work finished.
verify-quick: check test-quick

# The full gate: before a release, or when the owner asks for it.
verify: check test

# sccache and mold are used when installed, and only from here: written into Cargo.toml or .cargo/config.toml they
# would leak into cross builds. mold: unix except Apple.
export RUSTC_WRAPPER := `command -v sccache || true`
export RUSTFLAGS := if os() == "macos" { "" } else if os_family() == "unix" { `command -v mold >/dev/null && echo "-C link-arg=-fuse-ld=mold" || true` } else { "" }

# Which SQLite the recipes build with. `bundled` compiles it, as the published crate does by default. `system` links the
# one installed, which spares its compile: `just sqlite=system test-quick`, or `export GK_SQLITE=system` for a shell. The
# two have different features, so cargo keeps both builds, and changing between them rebuilds nothing.
sqlite := env("GK_SQLITE", "bundled")
no_features := if sqlite == "system" { "--no-default-features" } else if sqlite == "bundled" { "" } else { error("sqlite (or GK_SQLITE) is `bundled` or `system`") }
# (`--all-features` has `bundled` among them.)
all_features := if sqlite == "system" { "--no-default-features --features=modern-full" } else { "--all-features" }

# A recipe that builds for another target starts each command with `env -u RUSTFLAGS`: mold is the host's linker.

build-rust:
    cargo build -q {{ no_features }}

fmt-rust:
    cargo fmt --all

each_feature := "--features=" + replace("backup blob collation functions hooks limits load_extension serialize trace window", " ", " --features=")

# What crosses the crate's boundary is a method of a trait in `src/contracts/`: no public function and no public trait
# anywhere else (src/AGENTS.md, "Code rules").
check-contracts:
    ! grep -rnE '^\s*pub ((const|async|unsafe|extern "[^"]*") )*(fn|trait) ' src --include='*.rs' --exclude-dir=contracts

# No test in `src/`, and nothing there for tests alone: they are in `tests/` (tests/AGENTS.md, "Layout").
check-no-tests:
    ! grep -rnE '#!?\[(test\]|cfg(_attr)?\(.*\btest\b)' src --include='*.rs'

# No import cycle in `src/`, every helper in `src/helpers/`, and no code in a `lib.rs` or `mod.rs`. The check's own tests first.
check-modules:
    scripts/test_check_modules.py 2>&1 | tail -n 1
    scripts/check_modules.py

# Clippy with no features, with every feature, and with each feature that gates code here on its own, which catches
# a feature that needs another it does not turn on.
check-rust:
    cargo fmt --all -- --check -l
    for features in "" "{{ all_features }}" {{ each_feature }}; do cargo clippy -q --workspace --all-targets {{ no_features }} ${features#--no-default-features } --message-format=short -- -D warnings; done

# Every test run is watched. A check comes once a minute and prints a NAG line. It kills the run after
# `stall_checks` checks in a row with no new progress, and at a total ceiling however much progress there is.
# Progress is a marker line not seen before (`--OK-- name`, `--KO-- name`, `--PROGRESS-- name counters`) or a test
# libtest reports as done; a line repeated unchanged is not. Passing runs show counts, failing ones everything but
# the passes; the whole output stays in the log under the target directory. A test that declares a longer quiet
# step is run with `just stall_checks=6 test-watch <filter>`.
export nag_seconds := "60"
export stall_checks := "3"

# Miri and loom run in two tiers. The fast tier is every test outside a module named `full`, under a deadline that
# fails the run: run it on every change. The full tier adds the `full` modules and more seeds, and starts only
# after the fast tier passes. An optional filter narrows either to one module. Not part of `verify` until the
# repository has such tests: add `miri-fast` and `loom-fast` to it then.
# They need a nightly toolchain with the miri component, and the loom models behind `cfg(loom)` in tests whose
# path contains `loom`.
fast_deadline := "180"
# The nightly miri runs on. Pin a dated one (`nightly-YYYY-MM-DD`) when the repository adds miri tests, for the same
# reason rust-toolchain.toml pins stable: miri's checks and flags change from one nightly to the next.
nightly := "nightly"
full_deadline := "1800"
# Copies of battle-tested libraries (src/helpers/AGENTS.md): their tests are not run under miri.
copied_code := "--skip helpers::foldhash:: --skip helpers::memchr:: --skip helpers::simdutf8::"
miri_flags := "-Zmiri-strict-provenance -Zmiri-symbolic-alignment-check"

# watch <name> <ceiling seconds> <must run a test: 0|1> <command...>
watch := '''
count() { { grep -a -o -E -- "$1" "$2" || true; } | wc -l; }
progress() {
    local marks dots
    marks="$({ grep -a -o -E -- '--(OK|KO|PROGRESS)-- .*' "$1" || true; } | sort -u | wc -l)"
    dots="$({ grep -a -o -E '^[.]+' "$1" || true; } | tr -d '\n' | wc -c)"
    echo $((marks + dots))
}
watch() {
    local name="$1" ceiling="$2" need="$3" dir log pid code=0 start=$SECONDS next now
    local seen=0 quiet=0 checks=0 shown=0 lines stalled=0 ok ko passed
    shift 3
    dir="${CARGO_TARGET_DIR:-target}/test-logs"
    mkdir -p "$dir"
    log="$dir/$name.log"
    : >"$log"
    timeout -k 10 "$ceiling" "$@" >"$log" 2>&1 &
    pid=$!
    # However this script ends, the run does not outlive it.
    trap 'kill -TERM "$pid" 2>/dev/null || true' EXIT
    trap 'exit 130' INT TERM HUP
    next=$((SECONDS + $nag_seconds))
    while kill -0 "$pid" 2>/dev/null; do
        sleep 0.2
        ((SECONDS >= next)) || continue
        next=$((SECONDS + $nag_seconds))
        checks=$((checks + 1))
        now="$(progress "$log")"
        if ((now > seen)); then quiet=0; else quiet=$((quiet + 1)); fi
        seen=$now
        lines="$(wc -l <"$log")"
        { head -n "$lines" "$log" | tail -n +$((shown + 1)) | grep -a -o -E -- '--(KO|PROGRESS)-- .*' || true; } | awk '!again[$0]++' | tail -n 20
        shown=$lines
        echo "NAG   $name: check $checks, $((SECONDS - start)) s, progress $now, quiet $quiet of $stall_checks"
        if ((quiet >= $stall_checks)); then
            stalled=1
            kill -TERM "$pid" 2>/dev/null || true
            break
        fi
    done
    wait "$pid" || code=$?
    trap - EXIT INT TERM HUP
    ok="$(count '--OK-- ' "$log")"
    ko="$(count '--KO-- ' "$log")"
    passed="$({ grep -a -o -E '[0-9]+ passed;' "$log" || true; } | awk '{ n += $1 } END { print n + 0 }')"
    if ((stalled || code != 0 || ko > 0)); then
        sed -E -e '/--PROGRESS-- /d' -e '/--OK-- |^[.]+/ { s/--OK-- .*//; s/^[.]+( [0-9]+\/[0-9]+)?//; /^$/d; }' "$log"
        { grep -a -o -E -- '--PROGRESS-- .*' "$log" || true; } | tail -n 5
    fi
    echo "tests $name: $ok --OK--, $ko --KO--; libtest passed $passed. Log: $log"
    if ((stalled)); then
        echo "FAIL  stalled: no new progress in $stall_checks checks. Name the cause before running it again."
        exit 1
    fi
    if ((code == 124 || code == 137)); then
        echo "FAIL  over the $ceiling s ceiling. A hang is a finding; otherwise split the test or model."
        exit 1
    fi
    ((code == 0)) || exit "$code"
    if ((ko > 0)); then
        echo "FAIL  a --KO-- in a run that passed: a test that never called pass()"
        exit 1
    fi
    if ((need && passed == 0)); then
        echo "FAIL  no test ran"
        exit 1
    fi
}
# Loom reads limits from the environment, and a run they cut short passes.
for variable in $(compgen -e LOOM_ || true); do unset "$variable"; done
'''

# Every test, watched. The build is outside the clock.
test-rust:
    #!/usr/bin/env bash
    set -euo pipefail
    {{ watch }}
    # The test crate, and the examples in the library's documentation. Without the features too: closures are held to
    # stricter rules without `hooks`.
    for features in "{{ all_features }}" "{{ no_features }}"; do
        name=""
        [[ "$features" != "{{ all_features }}" ]] || name="-all"
        cargo test -q --workspace $features --no-run
        watch "test$name" {{ full_deadline }} 0 cargo test -q --workspace $features
    done

# The two tests that take about 10 s each whatever the machine: a race looked for over a fixed time, and a wait as long as
# rusqlite's own. Only `test-quick` leaves them out.
long_tests := "--skip a_read_beside_rolled_back_transactions_on_a_rollback_journal_is_not_refused --skip reader_opened_behind_a_lock::is_not_left_read_only"

# Every test but the two long ones, with all features: while editing. Part of the quick gate, `verify-quick`.
test-quick:
    #!/usr/bin/env bash
    set -euo pipefail
    {{ watch }}
    cargo test -q --workspace {{ all_features }} --no-run
    watch test-quick {{ full_deadline }} 1 cargo test -q --workspace {{ all_features }} -- {{ long_tests }}

# The tests a filter selects, watched: one big test while it is being written or debugged.
test-watch *filter:
    #!/usr/bin/env bash
    set -euo pipefail
    {{ watch }}
    cargo test -q --workspace {{ all_features }} --no-run
    watch test-watch {{ full_deadline }} 1 cargo test -q --workspace {{ all_features }} {{ filter }}

# Small miri tests. The build is outside the deadline.
miri-fast *filter:
    #!/usr/bin/env bash
    set -euo pipefail
    {{ watch }}
    unset RUSTC_WRAPPER # miri ignores a wrapper, with a warning per build
    export MIRIFLAGS="{{ miri_flags }}"
    cargo +{{ nightly }} miri test -q --tests --no-run
    watch miri-fast {{ fast_deadline }} 1 cargo +{{ nightly }} miri test -q --tests {{ filter }} -- --skip full:: {{ copied_code }}

# The queue, the replies and the futures over sixteen interleavings, with a stand-in for the writer and no SQLite. The channel
# keeps tagged integers for pointers, which strict provenance refuses.
miri-stand-in:
    env -u RUSTC_WRAPPER MIRIFLAGS="-Zmiri-permissive-provenance -Zmiri-symbolic-alignment-check -Zmiri-disable-isolation -Zmiri-many-seeds=0..16" timeout {{ full_deadline }} cargo +{{ nightly }} miri test -q -p adaptif-gatotkaca-sqlite-tests --test sqlite_unit stand_in

# The layer over the WAL file (`writing/wal_file.rs`), as SQLite calls it, on a VFS of the test's: no SQLite.
miri-wal-file:
    env -u RUSTC_WRAPPER MIRIFLAGS="{{ miri_flags }}" timeout {{ fast_deadline }} cargo +{{ nightly }} miri test -q -p adaptif-gatotkaca-sqlite-tests --test sqlite_unit wal_file

# Every miri test over sixteen seeds, after the small ones pass.
miri-full *filter: (miri-fast filter)
    #!/usr/bin/env bash
    set -euo pipefail
    {{ watch }}
    unset RUSTC_WRAPPER
    export MIRIFLAGS="{{ miri_flags }} -Zmiri-many-seeds=0..16"
    watch miri-full {{ full_deadline }} 1 cargo +{{ nightly }} miri test -q --tests {{ filter }} -- {{ copied_code }}

# Small loom models. Their own target directory: `--cfg loom` would rebuild the normal one.
loom-fast filter="loom":
    #!/usr/bin/env bash
    set -euo pipefail
    {{ watch }}
    export RUSTFLAGS="${RUSTFLAGS:-} --cfg loom"
    unset CARGO_ENCODED_RUSTFLAGS
    cargo test -q --tests --target-dir "${CARGO_TARGET_DIR:-target}/loom" --no-run
    watch loom-fast {{ fast_deadline }} 1 cargo test -q --tests --target-dir "${CARGO_TARGET_DIR:-target}/loom" {{ filter }} -- --skip full::

# Every loom model, after the small ones pass.
loom-full filter="loom": (loom-fast filter)
    #!/usr/bin/env bash
    set -euo pipefail
    {{ watch }}
    export RUSTFLAGS="${RUSTFLAGS:-} --cfg loom"
    unset CARGO_ENCODED_RUSTFLAGS
    watch loom-full {{ full_deadline }} 1 cargo test -q --tests --target-dir "${CARGO_TARGET_DIR:-target}/loom" {{ filter }}

# After a phase is merged, in the main checkout: remove what miri and loom built and the records of worktrees whose
# directory is gone, then show the space left. A removed worktree takes its own target directory with it.
clean-leftovers:
    rm -rf "${CARGO_TARGET_DIR:-target}/miri" "${CARGO_TARGET_DIR:-target}/loom"
    git worktree prune
    df -h . | tail -n 1

# Every shell script in the repository, tracked or new, except the vendored skills: what the format hook formats.
shell_files := "git ls-files -z --cached --others --exclude-standard -- '*.sh' ':!:skills/'"

fmt-shell:
    {{ shell_files }} | xargs -0 -r shfmt -w -i 4 -ci

check-shell:
    {{ shell_files }} | xargs -0 -r shellcheck
    {{ shell_files }} | xargs -0 -r shfmt -d -i 4 -ci
