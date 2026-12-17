#!/usr/bin/env bash
# Standard 5-model council, always parallel (with one parallel retry round for empty/error outputs).
# Usage: tools/council_5.sh <prompt-file (relative to repo root)> <output-prefix (relative to repo root)>
set -u
cd "$(dirname "$0")/.." || exit 1
PROMPT_FILE="${1:?prompt file}"
PREFIX="${2:?output prefix}"

launch() {
  local provider="$1" model="$2" extra="$3"
  if [ "$extra" = "read" ]; then
    pi --provider "$provider" --model "$model" --thinking high -p --no-session -t read \
      "@$PROMPT_FILE" > "${PREFIX}_${4}.txt" 2>&1
  else
    pi --provider "$provider" --model "$model" --thinking high -p --no-session --no-tools \
      "@$PROMPT_FILE" > "${PREFIX}_${4}.txt" 2>&1
  fi
}

ok() {
  local f="$1"
  [ -f "$f" ] && [ "$(wc -c < "$f")" -gt 120 ] && ! grep -q "Argument list too long\|File not found:" "$f"
}

for round in 1 2; do
  pids=()
  for entry in \
    "sol62 ica-se-openai gpt-6.2-sol" \
    "sol61 ica-se-openai gpt-6.1-sol" \
    "terra ica-se-openai gpt-6.1-terra" \
    "glm ica-se-opensource rits/zai-org/glm-5-3 read" \
    "dsk opencode-go deepseek-v4.1-flash"; do
    set -- $entry
    name=$1; provider=$2; model=$3; extra=${4:-}
    out="${PREFIX}_${name}.txt"
    ok "$out" && continue
    rm -f "$out"
    ( launch "$provider" "$model" "$extra" "$name" ) &
    pids+=($!)
  done
  [ ${#pids[@]} -eq 0 ] && break
  for p in "${pids[@]}"; do wait "$p"; done
done

for name in sol62 sol61 terra glm dsk; do
  printf "%-6s %7s bytes\n" "$name" "$(wc -c < "${PREFIX}_${name}.txt" 2>/dev/null || echo 0)"
done
