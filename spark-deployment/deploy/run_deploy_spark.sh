#!/usr/bin/env bash
set -euo pipefail

# Bootstrapper for new Spark k8s deployment (suitable for the long-running Thrift-enabled pod)
# Places: repo/spark-deployment/deploy/run_deploy_spark.sh

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Determine REPO_ROOT by trying several common candidate locations so this script
# works when run from CI (where WORKSPACE may point to different checkout layouts)
candidates=()

# Try WORKSPACE first (Jenkins sets this)
if [[ -n "${WORKSPACE:-}" ]]; then
  candidates+=("${WORKSPACE%/}/lakehouse-deployment-ansible/spark-deployment")
  candidates+=("${WORKSPACE%/}/spark-deployment")
  candidates+=("${WORKSPACE%/}")
fi

# Also try locations relative to this script
candidates+=("$(cd "${SCRIPT_DIR}/.." && pwd)")
candidates+=("$(cd "${SCRIPT_DIR}/../.." && pwd)")
candidates+=("$(cd "${SCRIPT_DIR}/../../spark-deployment" && pwd 2>/dev/null || echo '')")

REPO_ROOT=""
for c in "${candidates[@]}"; do
  [[ -z "$c" ]] && continue
  # Prefer candidate that contains BOTH k8s_resources_spark AND inventory directories
  if [[ -d "$c/k8s_resources_spark" ]] && [[ -d "$c/inventory" ]]; then
    REPO_ROOT="$c"
    break
  fi
done

# If no candidate matched, fallback to script parent directory
if [[ -z "$REPO_ROOT" ]]; then
  REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
  echo "⚠️ Warning: Could not autodetect repo root; using ${REPO_ROOT}"
  echo "Expected structure: REPO_ROOT/{k8s_resources_spark,inventory,deploy}"
fi

INVENTORY="${INVENTORY:-$REPO_ROOT/inventory/hosts.ini}"
PV_PLAYBOOK="${PV_PLAYBOOK:-$REPO_ROOT/k8s_resources_spark/playbook_create_pv.yml}"
DEPLOY_PLAYBOOK="${DEPLOY_PLAYBOOK:-$REPO_ROOT/deploy/playbook_deploy_spark_job.yml}"

echo "🔍 Debug Info:"
echo "  WORKSPACE=${WORKSPACE:-<not set>}"
echo "  SCRIPT_DIR=$SCRIPT_DIR"
echo "  REPO_ROOT=$REPO_ROOT"
echo "  INVENTORY=$INVENTORY"
echo ""

function check_file() {
  local f="$1";
  if [[ -f "$f" ]]; then
    echo "✅ $f found"
    return 0
  else
    echo "❌ $f not found"
    return 1
  fi
}

echo "\n📋 Verifying required files..."
check_file "$INVENTORY" || exit 1
check_file "$PV_PLAYBOOK" || {
  echo "Hint: Expected PV playbook at $PV_PLAYBOOK. If your repository layout is different, set the environment variable PV_PLAYBOOK to the correct path." >&2
  exit 1
}
echo "(Note: the PV playbook also applies the Spark ConfigMap, Secret, Deployment and Service.)"

if check_file "$DEPLOY_PLAYBOOK"; then
  echo "Found optional deploy playbook: $DEPLOY_PLAYBOOK"
else
  echo "Optional deploy playbook not found; continuing with PV/Deployment playbook only. Set RUN_DEPLOY_PLAYBOOK=1 and ensure $DEPLOY_PLAYBOOK exists to enable it."
fi

echo "\n📡 Step 1: Test Ansible connectivity (ping)..."
if ! command -v ansible >/dev/null 2>&1; then
  echo "ansible not found in PATH; continuing but Ansible steps will fail if invoked."
else
  ansible -i "$INVENTORY" all -m ping || {
    echo "Ansible ping failed. If you prefer direct kubectl apply, re-run with SKIP_ANSIBLE=1";
  }
fi

# If SKIP_ANSIBLE=1 is set, or ansible is not desired, fall back to kubectl apply of the manifests
if [[ "${SKIP_ANSIBLE:-0}" == "1" ]]; then
  echo "\n📦 SKIP_ANSIBLE set — applying k8s manifests directly with kubectl"
  kubectl apply -f "$REPO_ROOT/k8s_resources_spark/"
  echo "Applied manifests from $REPO_ROOT/k8s_resources_spark/"
else
  echo "\n📦 Step 2: Create PV/PVC and deploy Spark resources via Ansible playbook"
  ansible-playbook -i "$INVENTORY" "$PV_PLAYBOOK"
fi

# Optionally run the deploy playbook which generates a spark-submit Pod manifest (ephemeral job driver)
if [[ -f "$DEPLOY_PLAYBOOK" && "${RUN_DEPLOY_PLAYBOOK:-0}" == "1" ]]; then
  echo "\n🚀 Step 3: Run deploy playbook to generate/submit a Spark job (ephemeral driver)"
  ansible-playbook -i "$INVENTORY" "$DEPLOY_PLAYBOOK"
else
  echo "\nℹ️ Skipping job-submission playbook. Set RUN_DEPLOY_PLAYBOOK=1 to enable it."
fi

echo "\n🎯 Done. What you can do next:" 
echo "- Check pod status: kubectl get pods -n spark"
echo "- Check logs: kubectl logs -l app=spark-client -n spark"

echo "\nTo connect Superset to Spark Thrift from outside the cluster you can port-forward the Thrift service:" 
echo "  kubectl -n spark port-forward svc/spark-thrift 10000:10000"
echo "Then use this SQLAlchemy URI in Superset (or local clients):"
echo "  hive://hive@localhost:10000/default"

echo "\nNotes:" 
echo "- The MinIO endpoint expected by this deployment is 'http://minio-api.minio.svc.cluster.local:9000' (adjust if your chart differs)."
echo "- MinIO credentials are created as a Secret in the 'spark' namespace by the playbook. For production, replace with a secure Secret management approach."

exit 0
