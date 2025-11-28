#!/usr/bin/env bash
set -euo pipefail

# Bootstrapper for new Spark k8s deployment (suitable for the long-running Thrift-enabled pod)
# Places: repo/spark-deployment/deploy/run_deploy_spark.sh

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="${REPO_ROOT:-$SCRIPT_DIR/..}"
INVENTORY="${INVENTORY:-$REPO_ROOT/inventory/hosts.ini}"
PV_PLAYBOOK="${PV_PLAYBOOK:-$REPO_ROOT/k8s_resources_spark/playbook_create_pv.yml}"
DEPLOY_PLAYBOOK="${DEPLOY_PLAYBOOK:-$REPO_ROOT/deploy/playbook_deploy_spark_job.yml}"

echo "Repository root: $REPO_ROOT"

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
check_file "$PV_PLAYBOOK" || exit 1
echo "(Note: the PV playbook also applies the Spark ConfigMap, Secret, Deployment and Service.)"

if check_file "$DEPLOY_PLAYBOOK"; then
  echo "Found optional deploy playbook: $DEPLOY_PLAYBOOK"
else
  echo "Optional deploy playbook not found; continuing with PV/Deployment playbook only."
fi

echo "\n📡 Step 1: Test Ansible connectivity (ping)..."
ansible -i "$INVENTORY" all -m ping || {
  echo "Ansible ping failed. If you prefer direct kubectl apply, re-run with SKIP_ANSIBLE=1";
}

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
