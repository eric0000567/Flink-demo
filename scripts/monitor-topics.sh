#!/usr/bin/env bash
# 即時監控 Flink 數字遮罩處理流程
# 同時顯示 input topic 和 output topic 的內容

set -e

KAFKA_NAMESPACE="${KAFKA_NAMESPACE:-kafka}"
KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-demo-kafka-kafka-bootstrap:9092}"
INPUT_TOPIC="${KAFKA_INPUT_TOPIC:-flink-input}"
OUTPUT_TOPIC="${KAFKA_OUTPUT_TOPIC:-flink-masked-output}"

# 顏色定義
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

echo -e "${BLUE}=== Flink 數字遮罩即時監控 ===${NC}"
echo -e "${YELLOW}Input Topic: ${INPUT_TOPIC}${NC}"
echo -e "${GREEN}Output Topic: ${OUTPUT_TOPIC}${NC}"
echo ""

# 檢查 Kafka Consumer Pod
if ! kubectl get pod kafka-consumer -n "$KAFKA_NAMESPACE" >/dev/null 2>&1; then
    echo "錯誤: 找不到 kafka-consumer pod"
    exit 1
fi

# 使用命名管道來同時處理兩個 topics
INPUT_FIFO=$(mktemp -u /tmp/flink-input-XXXXXX)
OUTPUT_FIFO=$(mktemp -u /tmp/flink-output-XXXXXX)

mkfifo "$INPUT_FIFO" "$OUTPUT_FIFO"

# 清理函數
cleanup() {
    rm -f "$INPUT_FIFO" "$OUTPUT_FIFO"
    kill $(jobs -p) 2>/dev/null || true
    exit 0
}

trap cleanup SIGINT SIGTERM EXIT

# 啟動 input topic 監控（背景執行）
(
    kubectl exec -n "$KAFKA_NAMESPACE" kafka-consumer -- \
        /opt/kafka/bin/kafka-console-consumer.sh \
        --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" \
        --topic "$INPUT_TOPIC" \
        --from-beginning 2>/dev/null | \
    while IFS= read -r line; do
        [[ -z "$line" ]] && continue
        [[ "$line" =~ "Processed a total of" ]] && continue
        echo -e "${RED}[INPUT]${NC}  $line" > "$INPUT_FIFO"
    done
) &

# 啟動 output topic 監控（背景執行）
(
    kubectl exec -n "$KAFKA_NAMESPACE" kafka-consumer -- \
        /opt/kafka/bin/kafka-console-consumer.sh \
        --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" \
        --topic "$OUTPUT_TOPIC" \
        --from-beginning 2>/dev/null | \
    while IFS= read -r line; do
        [[ -z "$line" ]] && continue
        [[ "$line" =~ "Processed a total of" ]] && continue
        echo -e "${GREEN}[OUTPUT]${NC} $line" > "$OUTPUT_FIFO"
    done
) &

# 從命名管道讀取並顯示
while true; do
    if read -t 0.1 line < "$INPUT_FIFO" 2>/dev/null; then
        echo -e "$line"
    fi
    if read -t 0.1 line < "$OUTPUT_FIFO" 2>/dev/null; then
        echo -e "$line"
    fi
done

