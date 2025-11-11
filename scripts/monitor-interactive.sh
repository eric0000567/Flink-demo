#!/usr/bin/env bash
# 簡單的互動式監控腳本
# 在一個終端中同時顯示 input 和 output，並可以發送測試訊息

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
CYAN='\033[0;36m'
NC='\033[0m' # No Color

clear
echo -e "${BLUE}╔════════════════════════════════════════════════════════╗${NC}"
echo -e "${BLUE}║     Flink 數字遮罩即時監控與測試工具                  ║${NC}"
echo -e "${BLUE}╚════════════════════════════════════════════════════════╝${NC}"
echo ""
echo -e "${YELLOW}Input Topic:  ${INPUT_TOPIC}${NC}"
echo -e "${GREEN}Output Topic: ${OUTPUT_TOPIC}${NC}"
echo ""
echo -e "${CYAN}使用說明:${NC}"
echo "  - 輸入訊息後按 Enter 發送到 input topic"
echo "  - 輸入 'exit' 或 'quit' 退出"
echo "  - 輸入 'clear' 清空畫面"
echo ""
echo -e "${BLUE}────────────────────────────────────────────────────────${NC}"
echo ""

# 檢查必要的 Pods
if ! kubectl get pod kafka-producer -n "$KAFKA_NAMESPACE" >/dev/null 2>&1; then
    echo -e "${RED}錯誤: 找不到 kafka-producer pod${NC}"
    exit 1
fi

if ! kubectl get pod kafka-consumer -n "$KAFKA_NAMESPACE" >/dev/null 2>&1; then
    echo -e "${RED}錯誤: 找不到 kafka-consumer pod${NC}"
    exit 1
fi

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
        echo -e "${GREEN}[OUTPUT]${NC} $line"
    done
) &
OUTPUT_PID=$!

# 清理函數
cleanup() {
    kill $OUTPUT_PID 2>/dev/null || true
    echo ""
    echo -e "${YELLOW}監控已停止${NC}"
    exit 0
}

trap cleanup SIGINT SIGTERM EXIT

# 主循環：讀取用戶輸入並發送
while true; do
    echo -e -n "${CYAN}[輸入訊息]${NC} "
    read -r user_input
    
    # 處理特殊命令
    case "$user_input" in
        exit|quit|q)
            cleanup
            ;;
        clear|c)
            clear
            echo -e "${BLUE}╔════════════════════════════════════════════════════════╗${NC}"
            echo -e "${BLUE}║     Flink 數字遮罩即時監控與測試工具                  ║${NC}"
            echo -e "${BLUE}╚════════════════════════════════════════════════════════╝${NC}"
            echo ""
            continue
            ;;
        "")
            continue
            ;;
        *)
            # 發送到 input topic
            echo -e "${RED}[INPUT]${NC}  $user_input"
            echo "$user_input" | kubectl exec -i kafka-producer -n "$KAFKA_NAMESPACE" -- \
                /opt/kafka/bin/kafka-console-producer.sh \
                --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" \
                --topic "$INPUT_TOPIC" 2>/dev/null || echo -e "${RED}發送失敗${NC}"
            ;;
    esac
done

