#!/usr/bin/env bash
# 使用 tmux 分割視窗同時監控 input 和 output topics

set -e

KAFKA_NAMESPACE="${KAFKA_NAMESPACE:-kafka}"
KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-demo-kafka-kafka-bootstrap:9092}"
INPUT_TOPIC="${KAFKA_INPUT_TOPIC:-flink-input}"
OUTPUT_TOPIC="${KAFKA_OUTPUT_TOPIC:-flink-masked-output}"

SESSION_NAME="flink-monitor"

# 檢查 tmux 是否安裝
if ! command -v tmux >/dev/null 2>&1; then
    echo "錯誤: 未安裝 tmux"
    echo "請先安裝: brew install tmux (macOS) 或 apt-get install tmux (Linux)"
    exit 1
fi

# 檢查 Kafka Consumer Pod
if ! kubectl get pod kafka-consumer -n "$KAFKA_NAMESPACE" >/dev/null 2>&1; then
    echo "錯誤: 找不到 kafka-consumer pod"
    exit 1
fi

# 如果 session 已存在，先刪除
tmux kill-session -t "$SESSION_NAME" 2>/dev/null || true

# 創建新的 tmux session，水平分割視窗
tmux new-session -d -s "$SESSION_NAME" -x 120 -y 40

# 分割視窗為上下兩部分
tmux split-window -v -t "$SESSION_NAME"

# 上半部分：監控 Input Topic
tmux send-keys -t "$SESSION_NAME:0.0" \
    "echo '=== INPUT TOPIC: $INPUT_TOPIC ===' && \
     kubectl exec -n $KAFKA_NAMESPACE kafka-consumer -- \
       /opt/kafka/bin/kafka-console-consumer.sh \
       --bootstrap-server $KAFKA_BOOTSTRAP_SERVERS \
       --topic $INPUT_TOPIC \
       --from-beginning" C-m

# 下半部分：監控 Output Topic
tmux send-keys -t "$SESSION_NAME:0.1" \
    "echo '=== OUTPUT TOPIC: $OUTPUT_TOPIC ===' && \
     kubectl exec -n $KAFKA_NAMESPACE kafka-consumer -- \
       /opt/kafka/bin/kafka-console-consumer.sh \
       --bootstrap-server $KAFKA_BOOTSTRAP_SERVERS \
       --topic $OUTPUT_TOPIC \
       --from-beginning" C-m

# 選擇上半部分視窗
tmux select-pane -t "$SESSION_NAME:0.0"

echo "tmux session '$SESSION_NAME' 已創建"
echo ""
echo "使用說明："
echo "  查看監控: tmux attach -t $SESSION_NAME"
echo "  退出監控: 按 Ctrl+B，然後按 D (detach) 或 X (kill session)"
echo "  切換視窗: Ctrl+B 然後按上下箭頭"
echo ""
echo "正在啟動 tmux session..."

sleep 2

# 附加到 session
tmux attach -t "$SESSION_NAME"

