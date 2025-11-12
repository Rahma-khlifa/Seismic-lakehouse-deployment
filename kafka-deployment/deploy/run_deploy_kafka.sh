#!/usr/bin/env bash
set -euo pipefail

# Helper to run the Kafka Ansible playbooks from a Linux control host (or WSL).
# Usage examples:
#   DRY_RUN=1 ./run_deploy_kafka.sh        # only run syntax checks
#   BECOME_ASK=1 ./run_deploy_kafka.sh     # prompt for sudo password if needed
#   DEBUG=1 ./run_deploy_kafka.sh          # enable bash -x

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# If WORKSPACE is provided (CI), use it; otherwise assume the repo is next to this script
if [[ -n "${WORKSPACE:-}" ]]; then
  REPO_ROOT="${WORKSPACE%/}/kafka-deployment"
else
  REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
fi

INVENTORY="$REPO_ROOT/inventory/hosts.ini"
PV_PLAYBOOK="$REPO_ROOT/k8s_resources/playbook_create_pv.yml"
DEPLOY_PLAYBOOK="$REPO_ROOT/deploy/playbook_deploy_kafka.yml"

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

# Ensure k8s_resources directory exists (playbook expects it)
if [[ ! -d "$REPO_ROOT/k8s_resources" ]]; then
  echo "❌ k8s_resources directory not found under $REPO_ROOT. The playbook expects templates and static manifests there." >&2
  exit 1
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

echo -e "\n📦 Étape 3 : Création des ressources PV/PVC pour Kafka..."
ansible-playbook -i "$INVENTORY" $ASK_ARG "$PV_PLAYBOOK" || { echo "❌ PV playbook failed" >&2; exit 6; }

echo -e "\n🚀 Étape 4 : Déploiement de Kafka (mode KRaft)..."
ansible-playbook -i "$INVENTORY" $ASK_ARG "$DEPLOY_PLAYBOOK" || { echo "❌ Deploy playbook failed" >&2; exit 7; }

echo -e "\n✅ Déploiement terminé."
echo "🔎 Vérifiez les services Kafka (NodePort) et adaptez l'URL en fonction des ports exposés dans vos manifests (ex: PLAINTEXT://<workerIP>:<nodePort>)"
