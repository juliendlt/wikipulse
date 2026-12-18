#!/usr/bin/env bash
# Hook PostToolUse : formate et vérifie avec ruff chaque fichier Python modifié par Claude.
# Code de sortie 2 = les erreurs sont renvoyées à Claude pour qu'il les corrige.
file="$(python3 -c 'import json,sys; print(json.load(sys.stdin).get("tool_input",{}).get("file_path",""))' 2>/dev/null)"
[[ "$file" == *.py && -f "$file" ]] || exit 0

cd "${CLAUDE_PROJECT_DIR:-.}" || exit 0
uv run --quiet ruff format "$file" >/dev/null 2>&1
if ! output="$(uv run --quiet ruff check --fix "$file" 2>&1)"; then
  echo "ruff a trouvé des problèmes dans $file :" >&2
  echo "$output" >&2
  exit 2
fi
exit 0
