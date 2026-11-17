#!/usr/bin/env bash
# Scan repository files for leaked internal, customer, or personal identifiers.
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "${SCRIPT_DIR}/.." && pwd)"

# Bracketed character classes prevent literal pattern strings from matching
# against this scanner script itself.
PATTERNS=(
  '[@]google[.]com'
  'alto[s]trat[.]com'
  '[c]orp[.]google'
  '\bgo/[a-z0-9_-]+'
  'goto[.]google[.]com'
  '[/]/depot/'
  '\bgoogle[3]/'
  '\b(b|cl)/[0-9]{4,}'
  'chat[.]google[.]com'
  'cloud[-]gtm'
  '\bgT[A]P\b'
  '\bE[D]P\b'
  '\bBundle [A]djustment\b'
  '\bDA [F]AST\b'
  '\bk[c]md\b'
  '[-][c]ompute[@]developer[.]gserviceaccount[.]com'
  '[a-z0-9-]+[-]playground[-][0-9]{6}'
  '\b[0-9]{12}\b'
)

if [[ -n "${EXTRA_FORBIDDEN_REGEX:-}" ]]; then
  PATTERNS+=("${EXTRA_FORBIDDEN_REGEX}")
fi

COMBINED_REGEX="$(IFS='|'; printf '%s' "${PATTERNS[*]}")"

FILES=()
while IFS= read -r -d '' rel_path; do
  if [[ -f "${REPO_ROOT}/${rel_path}" ]]; then
    FILES+=("${REPO_ROOT}/${rel_path}")
  fi
done < <(git -C "${REPO_ROOT}" ls-files -z --cached --others --exclude-standard)

if (( ${#FILES[@]} == 0 )); then
  echo "No repository files scanned."
  exit 0
fi

FOUND=0
for file_path in "${FILES[@]}"; do
  rc=0
  OUTPUT="$(grep -nEIH "${COMBINED_REGEX}" "${file_path}")" || rc=$?
  if (( rc > 1 )); then
    echo "Identifier hygiene check ERROR: grep failed (rc=${rc}) scanning ${file_path}." >&2
    exit 2
  fi
  if [[ -n "${OUTPUT}" ]]; then
    printf '%s\n' "${OUTPUT}"
    FOUND=1
  fi
done

if (( FOUND != 0 )); then
  echo "Identifier hygiene check FAILED: forbidden pattern(s) matched above." >&2
  exit 1
fi

echo "Identifier hygiene check PASSED (${#FILES[@]} files scanned)."
