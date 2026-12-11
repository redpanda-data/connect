#!/usr/bin/env bash
# exported-refs.sh - triage list of exported names in a Go package by how
# often non-test code refers to them.
#
# usage: exported-refs.sh <package-dir> [extra-search-dir ...]
#
# Collects the exported funcs, methods, types, struct fields and
# const/var block entries declared in the non-test .go files under
# <package-dir> (subpackages included), then counts, for each name:
#   nontest - lines in non-test files under the search dirs that mention it,
#             leaving out its declaration and comment-only lines
#   tests   - test files under the search dirs that mention it
# <package-dir> is always searched; pass the packages that import it as extra
# search dirs.
#
# Output: "nontest<TAB>tests<TAB>name<TAB>declared-at", lowest counts first.
# The counts are a heuristic for triage, not a verdict: a name with a low
# count still has to be read in context (interface methods, comments, names
# looked up by string). Written for bash 3.2 (macOS): no mapfile, no
# associative arrays.

set -eu

if [ $# -lt 1 ] || [ ! -d "$1" ]; then
  echo "usage: $0 <package-dir> [extra-search-dir ...]" >&2
  exit 2
fi

pkg=$1
# "$@" stays as given: the package dir first, then any extra search dirs.

tmp=$(mktemp -t exported-refs.XXXXXX)
trap 'rm -f "$tmp"' EXIT

# name<TAB>file:line for every exported declaration in non-test files.
find "$pkg" -name '*.go' ! -name '*_test.go' | sort | while read -r f; do
  awk -v file="$f" '
    # func Name( / func Name[ / func (r *T) Name(
    /^func / {
      line = $0
      sub(/^func (\([^)]*\) )?/, "", line)
      if (match(line, /^[A-Z][A-Za-z0-9_]*/)) print substr(line, 1, RLENGTH) "\t" file ":" NR
      next
    }
    # type Name ...
    /^type [A-Z]/ {
      split($0, a, /[ \t[]+/); print a[2] "\t" file ":" NR; next
    }
    # const/var Name = ... (single-line form)
    /^(const|var) [A-Z]/ {
      split($0, a, /[ \t=]+/); print a[2] "\t" file ":" NR; next
    }
    # one tab of indent: struct fields, interface methods, const/var block entries
    /^\t[A-Z][A-Za-z0-9_]*([ \t]|\(|$)/ && !/^\t[A-Z][A-Za-z0-9_]*[ \t]*:=/ {
      line = $0; sub(/^\t/, "", line)
      match(line, /^[A-Z][A-Za-z0-9_]*/); print substr(line, 1, RLENGTH) "\t" file ":" NR
    }
  ' "$f"
done | sort -u -t "$(printf '\t')" -k1,1 > "$tmp"

while IFS="$(printf '\t')" read -r id decl; do
  nontest=$(grep -rnw --include='*.go' -- "$id" "$@" 2>/dev/null \
    | grep -v '_test\.go:' \
    | grep -vE "^[^:]+:[0-9]+:[[:space:]]*//" \
    | grep -vE "^[^:]+:[0-9]+:func (\([^)]*\) )?${id}[[(]" \
    | grep -vE "^[^:]+:[0-9]+:type ${id}[[:space:][]" \
    | grep -vE "^[^:]+:[0-9]+:[[:space:]]+${id}([[:space:]]+[][*A-Za-z]|[[:space:]]*=[^=])" \
    | wc -l | tr -d ' ') || nontest=0
  tests=$(grep -rlw --include='*_test.go' -- "$id" "$@" 2>/dev/null | wc -l | tr -d ' ') || tests=0
  printf '%s\t%s\t%s\t%s\n' "$nontest" "$tests" "$id" "$decl"
done < "$tmp" | sort -n -k1,1 -k2,2
