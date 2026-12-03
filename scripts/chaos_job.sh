#!/usr/bin/env bash
# Runs `python -m busdelay.chaos <args>` as a one-off Job in the pipeline namespace and
# waits for it. Usage: scripts/chaos_job.sh <job-name> <image> <chaos args...>
set -euo pipefail
name=$1; image=$2; shift 2
args=$(printf '"%s", ' "$@"); args=${args%, }
kubectl -n pipeline delete job "$name" --ignore-not-found --wait=true >/dev/null
envfrom=""
if kubectl -n pipeline get configmap aws-outputs >/dev/null 2>&1; then
  envfrom='          envFrom: [{configMapRef: {name: aws-outputs}}]'
fi
# CHAOS_ENV="K1=v1 K2=v2" adds env vars (the kind smoke test points at DynamoDB Local).
extra_env=""
for kv in ${CHAOS_ENV:-}; do
  extra_env+="            - {name: ${kv%%=*}, value: \"${kv#*=}\"}"$'\n'
done
kubectl apply -f - <<YAML
apiVersion: batch/v1
kind: Job
metadata:
  name: $name
  namespace: pipeline
spec:
  backoffLimit: 0
  template:
    metadata:
      labels:
        app.kubernetes.io/name: $name
        bus-tracker/kafka-client: "true"
        bus-tracker/redis-client: "true"
    spec:
      serviceAccountName: chaos-checker
      restartPolicy: Never
      containers:
        - name: chaos
          image: $image
          command: ["python", "-m", "busdelay.chaos", $args]
          env:
            - {name: KAFKA_BOOTSTRAP, value: "bus-kafka-kafka-bootstrap.kafka.svc:9092"}
            - {name: REDIS_URL, value: "redis://redis:6379/0"}
${extra_env}${envfrom}
          resources:
            requests: {cpu: 500m, memory: 512Mi}
            limits: {memory: 1536Mi}
YAML
kubectl -n pipeline wait --for=condition=complete --timeout=${CHAOS_JOB_TIMEOUT:-1800s} "job/$name" || {
  kubectl -n pipeline logs "job/$name" --tail=50; exit 1; }
kubectl -n pipeline logs "job/$name" --tail=5
