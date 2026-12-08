#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
THELAKE_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
CHART_DIR="${THELAKE_ROOT}/deploy/helm/thelake-cluster"

WRITERS="${WRITERS:-1}"
DRIVERS="${DRIVERS:-1}"
CONCURRENCY="${CONCURRENCY:-16}"
DURATION="${DURATION:-60}"
BUFFER_SIZE_MB="${BUFFER_SIZE_MB:-128}"
PROFILE="${PROFILE:-agent_16k}"
BATCH_SESSIONS="${BATCH_SESSIONS:-2}"
IMAGE_REPO="${IMAGE_REPO:-ghcr.io/softprobe/thelake}"
IMAGE_TAG="${IMAGE_TAG:-sha-1c42f9bf076648bba7a74ceedf1879cdffd28599}"
GCS_BUCKET="${GCS_BUCKET:-softprobe-thelake}"
OUT_DIR="${OUT_DIR:-${SCRIPT_DIR}/results}"
mkdir -p "${OUT_DIR}"

RUN_ID="$(date -u +%Y%m%d-%H%M%S)-${WRITERS}w-${DRIVERS}d-$$"
NS="thelake-scale-${RUN_ID}"
RELEASE="thelake-scale"
GCS_PREFIX="bench/scale-${RUN_ID}"
GCS_URI="gs://${GCS_BUCKET}/${GCS_PREFIX}"

DRIVER_OUT="${OUT_DIR}/scale-${WRITERS}w-${RUN_ID}.json"
WRITER_LOG="${OUT_DIR}/scale-${WRITERS}w-${RUN_ID}-writer.log"
PG_LIVE="${OUT_DIR}/scale-${WRITERS}w-${RUN_ID}-pg-live.log"
TOP_LOG="${OUT_DIR}/scale-${WRITERS}w-${RUN_ID}-top.log"
SUMMARY_TXT="${OUT_DIR}/scale-${WRITERS}w-${RUN_ID}-summary.txt"
SAMPLER_PID=""

cleanup() {
  local rc=$?
  set +e
  if [[ -n "${SAMPLER_PID}" ]]; then
    kill "${SAMPLER_PID}" >/dev/null 2>&1 || true
    wait "${SAMPLER_PID}" >/dev/null 2>&1 || true
  fi
  echo "[teardown] cleaning up ${NS} and ${GCS_URI} (rc=${rc})..."
  helm uninstall "${RELEASE}" -n "${NS}" --wait >/dev/null 2>&1 || true
  kubectl delete namespace "${NS}" --wait=true --timeout=300s >/dev/null 2>&1 || true
  gcloud storage rm -r "${GCS_URI}" >/dev/null 2>&1 || true
  echo "[teardown] complete for ${NS}"
  exit "${rc}"
}
trap cleanup EXIT

if [[ -z "${GCS_HMAC_ACCESS_KEY_ID:-}" || -z "${GCS_HMAC_SECRET:-}" ]]; then
  GCS_HMAC_ACCESS_KEY_ID="$(kubectl -n staging get secret softprobe-gcs-hmac -o jsonpath='{.data.GCS_HMAC_ACCESS_KEY_ID}' | base64 -d)"
  GCS_HMAC_SECRET="$(kubectl -n staging get secret softprobe-gcs-hmac -o jsonpath='{.data.GCS_HMAC_SECRET}' | base64 -d)"
fi

echo "[deploy] ns=${NS} writers=${WRITERS} drivers=${DRIVERS} concurrency=${CONCURRENCY} duration=${DURATION}s buffer_mb=${BUFFER_SIZE_MB} pg=8vCPU/32Gi/1Gi-shm"
kubectl create namespace "${NS}"
kubectl label namespace "${NS}" app.kubernetes.io/part-of=thelake-bench run-id="${RUN_ID}" --overwrite

helm upgrade --install "${RELEASE}" "${CHART_DIR}" \
  -n "${NS}" \
  -f "${CHART_DIR}/values-large.yaml" \
  --set "image.repository=${IMAGE_REPO}" \
  --set "image.tag=${IMAGE_TAG}" \
  --set "gcs.bucket=${GCS_BUCKET}" \
  --set "gcs.prefix=${GCS_PREFIX}" \
  --set "gcs.hmacAccessKeyId=${GCS_HMAC_ACCESS_KEY_ID}" \
  --set "gcs.hmacSecret=${GCS_HMAC_SECRET}" \
  --set "ducklake.dataInliningRowLimit=0" \
  --set "postgres.maxConnections=800" \
  --set "writer.replicas=${WRITERS}" \
  --set "writer.writerPoolSize=4" \
  --set "writer.maxConcurrentFlushes=2" \
  --set "writer.flushIntervalSeconds=1" \
  --set "writer.bufferSizeMb=${BUFFER_SIZE_MB}" \
  --set "writer.maintenanceEnabled=false" \
  --set "reader.replicas=1" \
  --set "reader.resources.requests.cpu=2" \
  --set "reader.resources.requests.memory=4Gi" \
  --set "reader.resources.limits.cpu=2" \
  --set "reader.resources.limits.memory=4Gi" \
  --wait=false

echo "[wait] waiting for postgres and ${WRITERS} writers..."
kubectl -n "${NS}" rollout status statefulset/thelake-postgres --timeout=600s
kubectl -n "${NS}" rollout status deployment/thelake-writer --timeout=600s

(
  set +e
  while true; do
    ts="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    {
      echo "=== ${ts} ==="
      kubectl exec -i -n "${NS}" thelake-postgres-0 -- psql -U ducklake -d ducklake -At < "${SCRIPT_DIR}/sql/pg_live_contention_sample.sql" 2>/dev/null || true
    } >> "${PG_LIVE}"
    {
      echo "=== ${ts} ==="
      kubectl top pods -n "${NS}" 2>/dev/null || true
    } >> "${TOP_LOG}"
    sleep 3
  done
) &
SAMPLER_PID=$!

kubectl -n "${NS}" create configmap scale-scripts \
  --from-file=scale_driver.py="${SCRIPT_DIR}/scale_driver.py" \
  --from-file=bench_session_storage.py="${SCRIPT_DIR}/bench_session_storage.py" \
  --from-file=percentiles.py="${SCRIPT_DIR}/percentiles.py" \
  --from-file=process_cpu.py="${SCRIPT_DIR}/process_cpu.py"

WARMUP_BATCHES=$(( WRITERS * 4 ))
if [[ "${WARMUP_BATCHES}" -lt 8 ]]; then WARMUP_BATCHES=8; fi

cat <<EOF | kubectl -n "${NS}" apply -f -
apiVersion: batch/v1
kind: Job
metadata:
  name: scale-driver
spec:
  parallelism: ${DRIVERS}
  completions: ${DRIVERS}
  backoffLimit: 0
  template:
    metadata:
      annotations:
        sidecar.istio.io/inject: "false"
    spec:
      restartPolicy: Never
      securityContext:
        runAsNonRoot: true
        runAsUser: 1000
        fsGroup: 1000
      containers:
        - name: driver
          image: python:3.12-slim
          securityContext:
            allowPrivilegeEscalation: false
            runAsNonRoot: true
            runAsUser: 1000
          env:
            - name: HOME
              value: /tmp
          command: ["/bin/sh", "-c"]
          args:
            - |
              set -eu
              pip install --no-cache-dir -q --target /tmp/pydeps requests opentelemetry-proto protobuf >&2
              PYTHONPATH=/tmp/pydeps python3 /scripts/scale_driver.py \
                --write-url "http://thelake-writer:8080" \
                --read-url "http://thelake-reader:8080" \
                --data-root "${GCS_URI}" \
                --workspace-id "11111111-1111-4111-8111-111111111111" \
                --duration-seconds "${DURATION}" \
                --concurrency "${CONCURRENCY}" \
                --profile "${PROFILE}" \
                --batch-sessions "${BATCH_SESSIONS}" \
                --pool-batches 64 \
                --warmup-batches "${WARMUP_BATCHES}"
          resources:
            requests:
              cpu: "8"
              memory: "8Gi"
            limits:
              cpu: "8"
              memory: "8Gi"
          volumeMounts:
            - name: scripts
              mountPath: /scripts
              readOnly: true
      volumes:
        - name: scripts
          configMap:
            name: scale-scripts
EOF

echo "[bench] waiting for job/scale-driver..."
kubectl -n "${NS}" wait --for=condition=complete job/scale-driver --timeout=420s
kubectl -n "${NS}" logs -l job-name=scale-driver --prefix=true --tail=-1 > "${DRIVER_OUT}"
kubectl -n "${NS}" logs -l app=thelake-writer --prefix=true --tail=-1 > "${WRITER_LOG}"

{
  echo "=== DRIVER JSON ==="
  cat "${DRIVER_OUT}"
  echo ""
  echo "=== DUCKLAKE COMMITTED DATA FILES ==="
  kubectl exec -i -n "${NS}" thelake-postgres-0 -- psql -U ducklake -d ducklake < "${SCRIPT_DIR}/sql/pg_committed_files_summary.sql" 2>&1 || true
  echo "=== POD RESTARTS ==="
  kubectl get pods -n "${NS}" -o wide
} | tee "${SUMMARY_TXT}"

echo "[done] WRITERS=${WRITERS} artifacts in ${OUT_DIR}"
