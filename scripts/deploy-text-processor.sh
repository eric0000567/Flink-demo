#!/usr/bin/env bash
# 部署 Flink 文字處理作業（數字遮罩、轉小寫、髒話過濾）
set -euo pipefail

SCRIPT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

NAMESPACE="${FLINK_NAMESPACE:-flink}"
PY_JOB_FILE="${FLINK_PY_JOB:-$SCRIPT_ROOT/flink/text_processor.py}"
SESSION_MANIFEST="${FLINK_SESSION_MANIFEST:-$SCRIPT_ROOT/k8s/flink-session-cluster.yaml}"
SUBMIT_MANIFEST="${FLINK_SUBMIT_MANIFEST:-$SCRIPT_ROOT/k8s/flink-text-processor-submit.yaml}"
FLINK_CONF_FILE="${FLINK_CONF_FILE:-$SCRIPT_ROOT/conf/flink-conf.yaml}"

KUBECTL_BIN="${KUBECTL_BIN:-kubectl}"
KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-demo-kafka-kafka-bootstrap.kafka:9092}"
KAFKA_INPUT_TOPIC="${KAFKA_INPUT_TOPIC:-flink-input}"
KAFKA_OUTPUT_TOPIC="${KAFKA_OUTPUT_TOPIC:-flink-processed-output}"
KAFKA_GROUP_ID="${KAFKA_GROUP_ID:-flink-text-processor-group}"
FLINK_PARALLELISM_VALUE="${FLINK_PARALLELISM:-1}"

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
ensure_file "$PY_JOB_FILE"
ensure_file "$SESSION_MANIFEST"
ensure_file "$SUBMIT_MANIFEST"
ensure_file "$FLINK_CONF_FILE"

echo "[資訊] 建立或更新命名空間：$NAMESPACE"
"$KUBECTL_BIN" get namespace "$NAMESPACE" >/dev/null 2>&1 || "$KUBECTL_BIN" create namespace "$NAMESPACE"

echo "[資訊] 建立或更新 PyFlink 作業 ConfigMap。"
apply_configmap_from_file flink-text-processor-job "$PY_JOB_FILE"

echo "[資訊] 建立或更新 Flink 設定 ConfigMap。"
apply_configmap_from_file flink-conf "$FLINK_CONF_FILE"

echo "[資訊] 部署 Flink Session Cluster。"
"$KUBECTL_BIN" apply -f "$SESSION_MANIFEST" --namespace "$NAMESPACE"

wait_for_deployment flink-jobmanager
wait_for_deployment flink-taskmanager

echo "[資訊] 確保不存在舊的提交工作。"
"$KUBECTL_BIN" delete job/flink-text-processor-submit -n "$NAMESPACE" --ignore-not-found >/dev/null 2>&1 || true

TMP_JOB_MANIFEST="$(mktemp)"
trap 'rm -f "$TMP_JOB_MANIFEST"' EXIT

python3 - "$SUBMIT_MANIFEST" "$TMP_JOB_MANIFEST" \
  "$KAFKA_BOOTSTRAP_SERVERS" "$KAFKA_INPUT_TOPIC" "$KAFKA_OUTPUT_TOPIC" "$KAFKA_GROUP_ID" "$FLINK_PARALLELISM_VALUE" <<'PY'
import sys
from pathlib import Path

template_path = Path(sys.argv[1])
output_path = Path(sys.argv[2])
bootstrap = sys.argv[3]
input_topic = sys.argv[4]
output_topic = sys.argv[5]
group_id = sys.argv[6]
parallelism = sys.argv[7]

content = template_path.read_text()
content = (
    content.replace("__KAFKA_BOOTSTRAP_SERVERS__", bootstrap)
    .replace("__KAFKA_INPUT_TOPIC__", input_topic)
    .replace("__KAFKA_OUTPUT_TOPIC__", output_topic)
    .replace("__KAFKA_GROUP_ID__", group_id)
    .replace("__FLINK_PARALLELISM__", parallelism)
)
output_path.write_text(content)
PY

echo "[資訊] 提交文字處理作業（數字遮罩、轉小寫、髒話過濾）。"
"$KUBECTL_BIN" apply -f "$TMP_JOB_MANIFEST" --namespace "$NAMESPACE"

echo "[資訊] 等待 Flink 作業提交 Job 完成（流式作業會持續運行）。"
"$KUBECTL_BIN" wait job/flink-text-processor-submit \
  -n "$NAMESPACE" \
  --for=condition=Complete \
  --timeout=300s || {
  echo "[警告] 作業提交可能仍在進行中，請檢查 Pod 狀態"
  "$KUBECTL_BIN" get pods -n "$NAMESPACE" -l app=flink,component=submitter
}

echo "[完成] Flink Session Cluster 與文字處理作業已部署。"
echo "[提示] 流式作業會持續運行，可使用以下命令檢查作業狀態："
echo "  kubectl get pods -n $NAMESPACE -l app=flink"
echo "  kubectl logs -n $NAMESPACE -l app=flink,component=jobmanager"
echo ""
echo "[測試] 發送測試訊息："
echo "  echo 'Hello123World FUCK' | kubectl exec -i kafka-producer -n kafka -- \\"
echo "    /opt/kafka/bin/kafka-console-producer.sh \\"
echo "    --bootstrap-server demo-kafka-kafka-bootstrap:9092 \\"
echo "    --topic $KAFKA_INPUT_TOPIC"
echo ""
echo "[查看結果] 從 output topic 讀取："
echo "  kubectl exec -n kafka kafka-consumer -- \\"
echo "    /opt/kafka/bin/kafka-console-consumer.sh \\"
echo "    --bootstrap-server demo-kafka-kafka-bootstrap:9092 \\"
echo "    --topic $KAFKA_OUTPUT_TOPIC \\"
echo "    --from-beginning --max-messages 1"

