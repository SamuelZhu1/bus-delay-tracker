#!/usr/bin/env bash
# Times a rebuild from nothing: terraform apply in infra/envs/live, then waits until every
# Argo CD Application is Synced + Healthy and every pipeline pod is Ready.
# The image must be in ECR for the pipeline to come up (CI pushes it once the push role
# exists), so run this with the CI workflow dispatched right after the apply finishes.
# Usage: scripts/measure_rebuild.sh   (TF_VAR_translink_api_key set, backend.hcl in place)
set -euo pipefail
cd "$(dirname "$0")/../infra/envs/live"
mkdir -p ../../../results
start=$(date +%s)
terraform apply -auto-approve -input=false
applied=$(date +%s)
eval "$(terraform output -raw kubeconfig_command)"
echo "terraform apply took $((applied - start))s; waiting for Argo CD"
until [ "$(kubectl -n argocd get applications -o jsonpath='{range .items[*]}{.status.sync.status}/{.status.health.status}{"\n"}{end}' 2>/dev/null | grep -vc '^Synced/Healthy$')" = 0 ] \
      && [ "$(kubectl -n argocd get applications --no-headers 2>/dev/null | wc -l)" -ge 8 ]; do
  sleep 15
done
kubectl -n pipeline wait --for=condition=Ready pod -l app.kubernetes.io/part-of=bus-tracker --timeout=900s
done_at=$(date +%s)
printf '{"terraform_apply_s": %d, "total_s": %d}\n' $((applied - start)) $((done_at - start)) | tee ../../../results/rebuild.json
