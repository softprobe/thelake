#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
THELAKE_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
CHART_DIR="${THELAKE_ROOT}/deploy/helm/thelake-cluster"

SIZE="${SIZE:-small}"
PROFILE="${PROFILE:-tool_agent}"
SESSIONS="${SESSIONS:-100}"
BATCH_SESSIONS="${BATCH_SESSIONS:-5}"
DAYS="${DAYS:-3}"
ENTROPY="${ENTROPY:-realistic}"
CONCURRENCY="${CONCURRENCY:-8}"
TRIALS="${TRIALS:-5}"
FORMAT="${FORMAT:-protobuf}"
GCS_BUCKET="${GCS_BUCKET:-softprobe-thelake}"
SKIP_VARIANT_INGEST="${SKIP_VARIANT_INGEST:-0}"
if [[ "${SIZE}" == "small" ]]; then
  DRIVER_CPU="${DRIVER_CPU:-4}"
  DRIVER_MEM="${DRIVER_MEM:-4Gi}"
else
  DRIVER_CPU="${DRIVER_CPU:-8}"
  DRIVER_MEM="${DRIVER_MEM:-8Gi}"
fi

VALUES_FILE="${CHART_DIR}/values-${SIZE}.yaml"
if [[ ! -f "${VALUES_FILE}" ]]; then
  echo "ERROR: unknown SIZE='${SIZE}', expected small|medium|large (${VALUES_FILE} not found)" >&2
  exit 1
fi

RUN_ID="$(date -u +%Y%m%d-%H%M%S)-$$"
NS="thelake-bench-${RUN_ID}"
RELEASE="thelake-bench"
GCS_PREFIX="bench/${RUN_ID}"
GCS_URI="gs://${GCS_BUCKET}/${GCS_PREFIX}"
OUT_DIR="${OUT_DIR:-${SCRIPT_DIR}/results}"
mkdir -p "${OUT_DIR}"
BENCH_OUT="${OUT_DIR}/cluster-${SIZE}-${RUN_ID}.json"
METRICS_OUT="${OUT_DIR}/cluster-${SIZE}-${RUN_ID}-k8s-pg.txt"
TOP_OUT="${OUT_DIR}/cluster-${SIZE}-${RUN_ID}-top.log"
WRITER_LOG="${OUT_DIR}/cluster-${SIZE}-${RUN_ID}-writer.log"
READER_LOG="${OUT_DIR}/cluster-${SIZE}-${RUN_ID}-reader.log"

cleanup() {
  local rc=$?
  set +e
  if [[ ${rc} -ne 0 ]]; then
    echo "[debug] non-zero exit (${rc}), capturing pod/job status and recent logs..."
    kubectl get pods -n "${NS}" -o wide 2>&1 || true
    kubectl logs -n "${NS}" job/thelake-bench-driver --tail=50 2>&1 || true
    kubectl logs -n "${NS}" -l app=thelake-reader --tail=30 2>&1 || true
    kubectl logs -n "${NS}" -l app=thelake-writer --tail=30 2>&1 || true
  fi
  echo "[teardown] cleaning up run ${RUN_ID} (exit=${rc})..."
  helm uninstall "${RELEASE}" -n "${NS}" --wait >/dev/null 2>&1 || true
  if kubectl get namespace "${NS}" >/dev/null 2>&1; then
    kubectl delete namespace "${NS}" --wait=true --timeout=300s || true
  fi
  gcloud storage rm -r "${GCS_URI}" >/dev/null 2>&1 || true
  echo "[teardown] complete for namespace=${NS} gcs=${GCS_URI}"
  exit "${rc}"
}
trap cleanup EXIT

if [[ -z "${GCS_HMAC_ACCESS_KEY_ID:-}" || -z "${GCS_HMAC_SECRET:-}" ]]; then
  echo "[setup] reading GCS HMAC credentials from staging/softprobe-gcs-hmac..."
  GCS_HMAC_ACCESS_KEY_ID="$(kubectl -n staging get secret softprobe-gcs-hmac -o jsonpath='{.data.GCS_HMAC_ACCESS_KEY_ID}' | base64 -d)"
  GCS_HMAC_SECRET="$(kubectl -n staging get secret softprobe-gcs-hmac -o jsonpath='{.data.GCS_HMAC_SECRET}' | base64 -d)"
fi

if [[ -z "${GCS_HMAC_ACCESS_KEY_ID}" || -z "${GCS_HMAC_SECRET}" ]]; then
  echo "ERROR: missing GCS_HMAC_ACCESS_KEY_ID or GCS_HMAC_SECRET" >&2
  exit 1
fi

echo "[deploy] creating namespace ${NS} (size=${SIZE}, gcs=${GCS_URI})..."
kubectl create namespace "${NS}"
kubectl label namespace "${NS}" app.kubernetes.io/part-of=thelake-bench run-id="${RUN_ID}" --overwrite

HELM_EXTRA_ARGS="${HELM_EXTRA_ARGS:-}"
echo "[deploy] installing Helm release ${RELEASE}..."
helm upgrade --install "${RELEASE}" "${CHART_DIR}" \
  -n "${NS}" \
  -f "${VALUES_FILE}" \
  --set "gcs.bucket=${GCS_BUCKET}" \
  --set "gcs.prefix=${GCS_PREFIX}" \
  --set "gcs.hmacAccessKeyId=${GCS_HMAC_ACCESS_KEY_ID}" \
  --set "gcs.hmacSecret=${GCS_HMAC_SECRET}" \
  ${HELM_EXTRA_ARGS} \
  --wait=false

echo "[wait] waiting for postgres, writer, and reader rollouts..."
kubectl -n "${NS}" rollout status statefulset/thelake-postgres --timeout=300s
kubectl -n "${NS}" rollout status deployment/thelake-writer --timeout=300s
kubectl -n "${NS}" rollout status deployment/thelake-reader --timeout=300s

echo "[bench] uploading benchmark scripts ConfigMap and launching in-cluster driver Job..."
kubectl -n "${NS}" create configmap thelake-bench-scripts \
  --from-file=bench_session_storage.py="${SCRIPT_DIR}/bench_session_storage.py" \
  --from-file=percentiles.py="${SCRIPT_DIR}/percentiles.py" \
  --from-file=process_cpu.py="${SCRIPT_DIR}/process_cpu.py"

SKIP_FLAG=""
if [[ "${SKIP_VARIANT_INGEST}" == "1" ]]; then
  SKIP_FLAG="--skip-variant-ingest"
fi
EXTRA_BENCH_ARGS="${EXTRA_BENCH_ARGS:-}"

cat <<EOF | kubectl -n "${NS}" apply -f -
apiVersion: batch/v1
kind: Job
metadata:
  name: thelake-bench-driver
spec:
  backoffLimit: 0
  template:
    metadata:
      labels:
        app: thelake-bench-driver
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
              PYTHONPATH=/tmp/pydeps python3 /scripts/bench_session_storage.py \
                --write-url "http://thelake-writer:8080" \
                --read-url "http://thelake-reader:8080" \
                --data-root "${GCS_URI}" \
                --format "${FORMAT}" \
                --profile "${PROFILE}" \
                --sessions "${SESSIONS}" \
                --batch-sessions "${BATCH_SESSIONS}" \
                --days "${DAYS}" \
                --entropy "${ENTROPY}" \
                --concurrency "${CONCURRENCY}" \
                --trials "${TRIALS}" \
                --no-keepalive \
                ${SKIP_FLAG} \
                ${EXTRA_BENCH_ARGS}
          resources:
            requests:
              cpu: "${DRIVER_CPU}"
              memory: "${DRIVER_MEM}"
            limits:
              cpu: "${DRIVER_CPU}"
              memory: "${DRIVER_MEM}"
          volumeMounts:
            - name: scripts
              mountPath: /scripts
              readOnly: true
      volumes:
        - name: scripts
          configMap:
            name: thelake-bench-scripts
EOF

echo "[bench] waiting for in-cluster job/thelake-bench-driver (sessions=${SESSIONS}, batch=${BATCH_SESSIONS}, days=${DAYS}, concurrency=${CONCURRENCY})..."
DEADLINE=$(( $(date +%s) + 2400 ))
SAMPLE_TICK=0
while true; do
  COMPLETE=$(kubectl -n "${NS}" get job thelake-bench-driver -o jsonpath='{.status.conditions[?(@.type=="Complete")].status}' 2>/dev/null || true)
  FAILED=$(kubectl -n "${NS}" get job thelake-bench-driver -o jsonpath='{.status.conditions[?(@.type=="Failed")].status}' 2>/dev/null || true)
  if [[ "${COMPLETE}" == "True" ]]; then
    break
  fi
  if [[ "${FAILED}" == "True" ]]; then
    echo "ERROR: job/thelake-bench-driver failed" >&2
    kubectl -n "${NS}" logs job/thelake-bench-driver --tail=100 >&2 || true
    exit 1
  fi
  if [[ $((SAMPLE_TICK % 2)) -eq 0 ]]; then
    TS=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    kubectl top pods -n "${NS}" --no-headers 2>/dev/null | sed "s/^/${TS} /" >> "${TOP_OUT}" || true
  fi
  SAMPLE_TICK=$((SAMPLE_TICK + 1))
  if [[ $(date +%s) -ge ${DEADLINE} ]]; then
    echo "ERROR: timed out waiting for job/thelake-bench-driver" >&2
    exit 1
  fi
  sleep 5
done
kubectl -n "${NS}" logs job/thelake-bench-driver > "${BENCH_OUT}"
kubectl -n "${NS}" logs -l app=thelake-writer --prefix=true --tail=-1 > "${WRITER_LOG}" 2>&1 || true
kubectl -n "${NS}" logs -l app=thelake-reader --prefix=true --tail=-1 > "${READER_LOG}" 2>&1 || true
cat "${BENCH_OUT}"

echo "[metrics] collecting GCS size, pod resource usage, and PostgreSQL stats..."
{
  echo "=== GCS total size (${GCS_URI}) ==="
  gcloud storage du -s "${GCS_URI}" 2>&1 || true
  echo ""
  echo "=== kubectl top pods (${NS}) ==="
  kubectl top pods -n "${NS}" 2>&1 || true
  echo ""
  echo "=== kubectl get pods (${NS}) ==="
  kubectl get pods -n "${NS}" -o wide 2>&1 || true
  echo ""
  echo "=== Pod termination / restart diagnostics (${NS}) ==="
  kubectl get pods -n "${NS}" -o jsonpath='{range .items[*]}{.metadata.name}{" restarts="}{.status.containerStatuses[0].restartCount}{" lastReason="}{.status.containerStatuses[0].lastState.terminated.reason}{" exitCode="}{.status.containerStatuses[0].lastState.terminated.exitCode}{"\n"}{end}' 2>&1 || true
  echo ""
  echo "=== Writer logs (tail 30) ==="
  kubectl logs -n "${NS}" -l app=thelake-writer --tail=30 2>&1 || true
  echo ""
  echo "=== PostgreSQL stats ==="
  kubectl exec -n "${NS}" thelake-postgres-0 -- psql -U ducklake -d ducklake -c "
    SELECT state, wait_event_type, wait_event, count(*)
    FROM pg_stat_activity
    WHERE datname = 'ducklake'
    GROUP BY 1, 2, 3
    ORDER BY count(*) DESC;
  " 2>&1 || true
  kubectl exec -n "${NS}" thelake-postgres-0 -- psql -U ducklake -d ducklake -c "
    SELECT pg_size_pretty(pg_database_size('ducklake')) AS db_size,
           xact_commit, xact_rollback, blks_read, blks_hit, tup_returned, tup_fetched, tup_inserted
    FROM pg_stat_database
    WHERE datname = 'ducklake';
  " 2>&1 || true
  kubectl exec -n "${NS}" thelake-postgres-0 -- psql -U ducklake -d ducklake -c "
    SELECT schemaname, relname,
           pg_size_pretty(pg_total_relation_size(relid)) AS total_size,
           n_live_tup
    FROM pg_stat_user_tables
    ORDER BY pg_total_relation_size(relid) DESC
    LIMIT 15;
  " 2>&1 || true
  echo ""
  echo "=== Compaction outcomes (thelake_bench.maintenance_outcome) ==="
  kubectl exec -n "${NS}" thelake-postgres-0 -- psql -U ducklake -d ducklake -c "
    SELECT scope_key, pass_started_at, table_name, action, status, files_processed, files_created
    FROM thelake_bench.maintenance_outcome
    ORDER BY pass_started_at DESC, table_name
    LIMIT 30;
  " 2>&1 || true
  echo ""
  echo "=== Small-file & partition stats (ducklake_data_file) ==="
  kubectl exec -n "${NS}" thelake-postgres-0 -- psql -U ducklake -d ducklake -c "
    DO \$\$
    DECLARE
      s text;
    BEGIN
      FOR s IN
        SELECT table_schema FROM information_schema.tables
        WHERE table_name = 'ducklake_data_file' AND table_schema LIKE 'bench_%'
      LOOP
        RAISE NOTICE '=== Schema: % ===', s;
        EXECUTE format('CREATE OR REPLACE TEMP VIEW _v_df AS SELECT * FROM %I.ducklake_data_file', s);
      END LOOP;
    END \$\$;
    SELECT
      count(*) FILTER (WHERE end_snapshot IS NULL) AS active_files,
      count(*) FILTER (WHERE end_snapshot IS NOT NULL) AS expired_files,
      round(sum(file_size_bytes) FILTER (WHERE end_snapshot IS NULL) / 1048576.0, 2) AS active_mb,
      round(min(file_size_bytes) FILTER (WHERE end_snapshot IS NULL) / 1048576.0, 2) AS min_mb,
      round((percentile_cont(0.5) WITHIN GROUP (ORDER BY file_size_bytes) FILTER (WHERE end_snapshot IS NULL))::numeric / 1048576.0, 2) AS p50_mb,
      round((percentile_cont(0.95) WITHIN GROUP (ORDER BY file_size_bytes) FILTER (WHERE end_snapshot IS NULL))::numeric / 1048576.0, 2) AS p95_mb,
      round(max(file_size_bytes) FILTER (WHERE end_snapshot IS NULL) / 1048576.0, 2) AS max_mb
    FROM _v_df;
    SELECT
      CASE
        WHEN file_size_bytes < 1048576 THEN '<1MB'
        WHEN file_size_bytes < 10485760 THEN '1-10MB'
        WHEN file_size_bytes < 52428800 THEN '10-50MB'
        WHEN file_size_bytes < 104857600 THEN '50-100MB'
        ELSE '>=100MB'
      END AS size_bucket,
      count(*) AS files,
      round(sum(file_size_bytes) / 1048576.0, 2) AS total_mb,
      sum(record_count) AS total_rows
    FROM _v_df
    WHERE end_snapshot IS NULL
    GROUP BY 1
    ORDER BY min(file_size_bytes);
    SELECT
      regexp_replace(path, '/[^/]+$', '') AS partition_dir,
      count(*) FILTER (WHERE end_snapshot IS NULL) AS active_files,
      count(*) FILTER (WHERE end_snapshot IS NOT NULL) AS expired_files,
      round(sum(file_size_bytes) FILTER (WHERE end_snapshot IS NULL) / 1048576.0, 2) AS active_mb,
      round(avg(file_size_bytes) FILTER (WHERE end_snapshot IS NULL) / 1048576.0, 2) AS avg_mb,
      sum(record_count) FILTER (WHERE end_snapshot IS NULL) AS active_rows
    FROM _v_df
    GROUP BY 1
    ORDER BY 1 DESC
    LIMIT 20;
  " 2>&1 || true
} | tee "${METRICS_OUT}"

echo "[done] results saved to ${BENCH_OUT} and ${METRICS_OUT}"
