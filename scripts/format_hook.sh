#!/usr/bin/env bash
# Format one file of this repository with the formatter and configuration the gate uses: `just format-file <file>`.
#   scripts/format_hook.sh <file.rs|file.sh>
set -euo pipefail
[[ $# -eq 1 ]] || {
    echo "usage: $0 <file.rs|file.sh>" >&2
    exit 2
}
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
file="$(cd "$(dirname "$1")" && pwd -P)/$(basename "$1")"
[[ "$file" == "$root"/* && -f "$file" ]] || {
    echo "not a file of this repository: $1" >&2
    exit 1
}
case "$file" in
    # A `mod` line makes rustfmt format the files it names too; standard input is one file.
    *.rs)
        formatted="$(rustfmt --edition 2024 --config-path "$root/rustfmt.toml" <"$file")"
        printf '%s\n' "$formatted" | cmp -s - "$file" || printf '%s\n' "$formatted" >"$file"
        ;;
    *.sh) shfmt -w -i 4 -ci "$file" ;;
    *)
        echo "no formatter for $1: written by hand" >&2
        exit 1
        ;;
esac
