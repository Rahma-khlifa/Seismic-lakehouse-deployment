#!/usr/bin/env bash
set -euo pipefail

# Helper to run the DataHub Ansible playbooks from a Linux control host (or WSL).
# Usage examples:
#   DRY_RUN=1 ./run_deploy_datahub.sh        # only run syntax checks
#   BECOME_ASK=1 ./run_deploy_datahub.sh     # prompt for sudo password if needed
#   DEBUG=1 ./run_deploy_datahub.sh          # enable bash -x

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Determine repository root (support multiple CI checkout layouts).
# Priority:
# 1. If REPO_ROOT_OVERRIDE is set, use it.
# 2. If WORKSPACE contains a nested 'datahub-deployment' folder, prefer that.
# 3. If WORKSPACE contains the playbook at its root, use WORKSPACE.
# 4. Fall back to the script parent directory.

if [[ -n "${REPO_ROOT_OVERRIDE:-}" ]]; then
  REPO_ROOT="${REPO_ROOT_OVERRIDE%/}"
else
  candidates=()
  if [[ -n "${WORKSPACE:-}" ]]; then
    candidates+=("${WORKSPACE%/}/datahub-deployment" "${WORKSPACE%/}")
  fi
  candidates+=("$(cd "${SCRIPT_DIR}/.." && pwd)")

  REPO_ROOT=""
  for c in "${candidates[@]}"; do
    if [[ -f "$c/deploy/playbook_deploy_datahub.yml" ]] || [[ -f "$c/deploy/playbook_deploy_datahub.yaml" ]]; then
      REPO_ROOT="$c"
      break
    fi
  done

  if [[ -z "$REPO_ROOT" ]]; then
    # fallback to script parent
    REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
  fi
fi

INVENTORY="$REPO_ROOT/inventory/hosts.ini"
PV_PLAYBOOK="$REPO_ROOT/k8s_resources/playbook_create_pv.yml"
DEPLOY_PLAYBOOK="$REPO_ROOT/deploy/playbook_deploy_datahub.yml"

DEBUG="${DEBUG:-0}"
DRY_RUN="${DRY_RUN:-0}"
BECOME_ASK="${BECOME_ASK:-0}"

if [[ "$DEBUG" -eq 1 ]]; then
  set -x
fi

echo "🧭 Repo root: $REPO_ROOT"

if [[ ! -d "$REPO_ROOT" ]]; then
  echo "❌ Repo root not found: $REPO_ROOT" >&2
  exit 1
fi

echo "🧼 Listing $REPO_ROOT"
ls -al "$REPO_ROOT" || true

echo -e "\n📋 Vérification des fichiers requis..."
[[ -f "$INVENTORY" ]] || { echo "❌ INVENTORY introuvable: $INVENTORY" >&2; exit 1; }
[[ -f "$PV_PLAYBOOK" ]] || { echo "❌ PV_PLAYBOOK introuvable: $PV_PLAYBOOK" >&2; exit 1; }
[[ -f "$DEPLOY_PLAYBOOK" ]] || { echo "❌ DEPLOY_PLAYBOOK introuvable: $DEPLOY_PLAYBOOK" >&2; exit 1; }

# Ensure k8s_resources and manifests directory exist (playbook expects them)
# Ensure required directories exist under the detected repo root. We allow a couple of
# common layouts (repo root is the service folder, or the workspace root containing it).
if [[ -d "$REPO_ROOT/k8s_resources" ]]; then
  PV_DIR="$REPO_ROOT/k8s_resources"
elif [[ -d "$REPO_ROOT/datahub-deployment/k8s_resources" ]]; then
  PV_DIR="$REPO_ROOT/datahub-deployment/k8s_resources"
else
  echo "❌ k8s_resources directory not found under $REPO_ROOT or $REPO_ROOT/datahub-deployment. The playbook expects PV/PVC manifests there." >&2
  exit 1
fi

if [[ -d "$REPO_ROOT/projet/datahub_manifests" ]]; then
  MANIFESTS_DIR="$REPO_ROOT/projet/datahub_manifests"
elif [[ -d "$REPO_ROOT/datahub-deployment/projet/datahub_manifests" ]]; then
  MANIFESTS_DIR="$REPO_ROOT/datahub-deployment/projet/datahub_manifests"
else
  echo "⚠️ Warning: datahub manifests directory not found at expected locations. Ensure 'projet/datahub_manifests' exists under the service folder." >&2
  MANIFESTS_DIR="$REPO_ROOT/projet/datahub_manifests" # keep default; playbook will error later if missing
fi

echo "✅ Tous les fichiers requis sont présents."

# Ensure ansible-playbook is available
if ! command -v ansible-playbook >/dev/null 2>&1; then
  echo "❌ 'ansible-playbook' n'est pas installé ou pas dans PATH. Run this on a Linux control host or install Ansible/WSL." >&2
  exit 2
fi

ASK_ARG=""
if [[ "$BECOME_ASK" -eq 1 ]]; then
  ASK_ARG="--ask-become-pass"
fi

echo -e "\n📡 Étape 1 : Test de connectivité Ansible (ping)..."
ansible -i "$INVENTORY" all -m ping

echo -e "\n🔎 Étape 2 : Syntax-check des playbooks"
# Run syntax checks from repo root so relative playbook_dir references resolve properly
pushd "$REPO_ROOT" >/dev/null
ansible-playbook --inventory "$INVENTORY" --syntax-check "$PV_PLAYBOOK" || { echo "❌ PV playbook syntax check failed" >&2; popd >/dev/null; exit 3; }
ansible-playbook --inventory "$INVENTORY" --syntax-check "$DEPLOY_PLAYBOOK" || { echo "❌ Deploy playbook syntax check failed" >&2; popd >/dev/null; exit 4; }
popd >/dev/null

if [[ "$DRY_RUN" -eq 1 ]]; then
  echo "DRY_RUN=1; exiting after syntax checks."
  exit 0
fi

echo -e "\n📦 Étape 3 : Création des ressources PV/PVC pour DataHub (MySQL/Elasticsearch/DataHub)..."
ansible-playbook -i "$INVENTORY" $ASK_ARG "$PV_PLAYBOOK" || { echo "❌ PV playbook failed" >&2; exit 6; }

echo -e "\n🚀 Étape 4 : Déploiement de DataHub (playbook)..."
ansible-playbook -i "$INVENTORY" $ASK_ARG "$DEPLOY_PLAYBOOK" || { echo "❌ Deploy playbook failed" >&2; exit 7; }

echo -e "\n✅ Déploiement terminé."
echo "🔎 Vérifiez le status du GMS et du frontend via kubectl (namespace: datahub)"

exit 0
