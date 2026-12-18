#!/usr/bin/env bash
# Exécuté une fois à la création du conteneur.
set -uo pipefail

git config --global --add safe.directory /factory
git config --global --add safe.directory "$PWD"
git config --global pull.ff only

uv sync

if gh auth status >/dev/null 2>&1; then
  gh auth setup-git
  echo "✅ gh connecté"
else
  echo "ℹ️  Première fois ? Lance : gh auth login && gh auth refresh -s project && gh auth setup-git"
fi

if [[ ! -f /factory/factory.json ]]; then
  echo "⚠️  /factory/factory.json introuvable : la factory doit être clonée dans ~/ai-factory (WSL)."
fi

echo "✅ Conteneur prêt. Lance « claude » puis /cadrer, /dev, /a-valider, /retours, /etat."
