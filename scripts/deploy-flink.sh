#!/usr/bin/env bash
set -euo pipefail

SCRIPT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

NAMESPACE="${FLINK_NAMESPACE:-flink}"
INPUT_FILE="${FLINK_INPUT_FILE:-$SCRIPT_ROOT/data/word_source.txt}"
PY_JOB_FILE="${FLINK_PY_JOB:-$SCRIPT_ROOT/flink/wordcount_to_kafka.py}"
SESSION_MANIFEST="${FLINK_SESSION_MANIFEST:-$SCRIPT_ROOT/k8s/flink-session-cluster.yaml}"
SUBMIT_MANIFEST="${FLINK_SUBMIT_MANIFEST:-$SCRIPT_ROOT/k8s/flink-submit-job.yaml}"
FLINK_CONF_FILE="${FLINK_CONF_FILE:-$SCRIPT_ROOT/conf/flink-conf.yaml}"

KUBECTL_BIN="${KUBECTL_BIN:-kubectl}"
KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-demo-kafka-kafka-bootstrap.kafka:9092}"
KAFKA_OUTPUT_TOPIC="${KAFKA_OUTPUT_TOPIC:-flink-wordcount}"
FLINK_PARALLELISM_VALUE="${FLINK_PARALLELISM:-1}"
FLINK_INPUT_PATH="${FLINK_INPUT_PATH:-/opt/flink/input/word_source.txt}"

function ensure_kubectl() {
  if ! command -v "$KUBECTL_BIN" >/dev/null 2>&1; then
    echo "[錯誤] 未找到 kubectl，請先安裝或設定 KUBECTL_BIN。" >&2
    exit 1
  fi
}

function ensure_file() {
  local file_path="$1"
  if [[ ! -f "$file_path" ]]; then
    echo "[錯誤] 找不到檔案：$file_path" >&2
    exit 1
  fi
}

function apply_configmap_from_file() {
  local name="$1"
  local file_path="$2"
  "$KUBECTL_BIN" create configmap "$name" \
    --from-file="$(basename "$file_path")=$file_path" \
    --namespace "$NAMESPACE" \
    --dry-run=client \
    -o yaml | "$KUBECTL_BIN" apply -f -
}

function wait_for_deployment() {
  local deployment="$1"
  echo "[資訊] 等待 Deployment/$deployment Ready。"
  "$KUBECTL_BIN" wait deployment/"$deployment" \
    -n "$NAMESPACE" \
    --for=condition=Available \
    --timeout=300s
}

ensure_kubectl
ensure_file "$INPUT_FILE"
ensure_file "$PY_JOB_FILE"
ensure_file "$SESSION_MANIFEST"
ensure_file "$SUBMIT_MANIFEST"
ensure_file "$FLINK_CONF_FILE"

echo "[資訊] 建立或更新命名空間：$NAMESPACE"
"$KUBECTL_BIN" get namespace "$NAMESPACE" >/dev/null 2>&1 || "$KUBECTL_BIN" create namespace "$NAMESPACE"

echo "[資訊] 建立或更新輸入檔 ConfigMap。"
apply_configmap_from_file flink-word-source "$INPUT_FILE"

echo "[資訊] 建立或更新 PyFlink 作業 ConfigMap。"
apply_configmap_from_file flink-wordcount-job "$PY_JOB_FILE"

echo "[資訊] 建立或更新 Flink 設定 ConfigMap。"
apply_configmap_from_file flink-conf "$FLINK_CONF_FILE"

echo "[資訊] 部署 Flink Session Cluster。"
"$KUBECTL_BIN" apply -f "$SESSION_MANIFEST" --namespace "$NAMESPACE"

wait_for_deployment flink-jobmanager
wait_for_deployment flink-taskmanager

echo "[資訊] 確保不存在舊的提交工作。"
"$KUBECTL_BIN" delete job/flink-wordcount-submit -n "$NAMESPACE" --ignore-not-found >/dev/null 2>&1 || true

TMP_JOB_MANIFEST="$(mktemp)"
trap 'rm -f "$TMP_JOB_MANIFEST"' EXIT

python3 - "$SUBMIT_MANIFEST" "$TMP_JOB_MANIFEST" \
  "$KAFKA_BOOTSTRAP_SERVERS" "$KAFKA_OUTPUT_TOPIC" "$FLINK_INPUT_PATH" "$FLINK_PARALLELISM_VALUE" <<'PY'
import sys
from pathlib import Path

template_path = Path(sys.argv[1])
output_path = Path(sys.argv[2])
bootstrap = sys.argv[3]
topic = sys.argv[4]
input_path = sys.argv[5]
parallelism = sys.argv[6]

content = template_path.read_text()
content = (
    content.replace("__KAFKA_BOOTSTRAP_SERVERS__", bootstrap)
    .replace("__KAFKA_OUTPUT_TOPIC__", topic)
    .replace("__FLINK_INPUT_PATH__", input_path)
    .replace("__FLINK_PARALLELISM__", parallelism)
)
output_path.write_text(content)
PY

echo "[資訊] 提交 WordCount 作業。"
"$KUBECTL_BIN" apply -f "$TMP_JOB_MANIFEST" --namespace "$NAMESPACE"

echo "[資訊] 等待 Flink 作業提交 Job 完成。"
"$KUBECTL_BIN" wait job/flink-wordcount-submit \
  -n "$NAMESPACE" \
  --for=condition=Complete \
  --timeout=900s

echo "[完成] Flink Session Cluster 與 WordCount 範例作業已部署。"

