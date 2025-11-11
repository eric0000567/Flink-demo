#!/usr/bin/env bash
# End-to-End 測試腳本：驗證 Flink 數字遮罩功能
# 測試流程：
# 1. 確保 Kafka topics 存在
# 2. 部署 Flink 作業
# 3. 發送測試訊息到 input topic
# 4. 從 output topic 讀取結果並驗證

set -eo pipefail

SCRIPT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

KUBECTL_BIN="${KUBECTL_BIN:-kubectl}"
KAFKA_NAMESPACE="${KAFKA_NAMESPACE:-kafka}"
FLINK_NAMESPACE="${FLINK_NAMESPACE:-flink}"
KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-demo-kafka-kafka-bootstrap.kafka:9092}"
INPUT_TOPIC="${KAFKA_INPUT_TOPIC:-flink-input}"
OUTPUT_TOPIC="${KAFKA_OUTPUT_TOPIC:-flink-masked-output}"

# 測試資料：包含數字的文字
TEST_MESSAGES=(
    "Hello123World"
    "My phone number is 0912345678"
    "Price: $99.99"
    "Order ID: 12345"
    "Test message with 456 numbers"
)

EXPECTED_MASKED=(
    "Hello***World"
    "My phone number is **********"
    "Price: $**.**"
    "Order ID: *****"
    "Test message with *** numbers"
)

function log_info() {
    echo "[資訊] $*"
}

function log_error() {
    echo "[錯誤] $*" >&2
}

function log_success() {
    echo "[成功] $*"
}

function ensure_kubectl() {
    if ! command -v "$KUBECTL_BIN" >/dev/null 2>&1; then
        log_error "未找到 kubectl，請先安裝或設定 KUBECTL_BIN。"
        exit 1
    fi
}

function create_kafka_topic() {
    local topic_name="$1"
    log_info "檢查 Kafka topic: $topic_name"
    
    if "$KUBECTL_BIN" get kafkatopic "$topic_name" -n "$KAFKA_NAMESPACE" >/dev/null 2>&1; then
        log_info "Topic $topic_name 已存在"
        return 0
    fi
    
    log_info "建立 Kafka topic: $topic_name"
    "$KUBECTL_BIN" apply -f - <<EOF
apiVersion: kafka.strimzi.io/v1beta2
kind: KafkaTopic
metadata:
  name: $topic_name
  namespace: $KAFKA_NAMESPACE
  labels:
    strimzi.io/cluster: demo-kafka
spec:
  partitions: 1
  replicas: 1
EOF
}

function wait_for_topic() {
    local topic_name="$1"
    log_info "等待 topic $topic_name 準備就緒..."
    "$KUBECTL_BIN" wait kafkatopic/"$topic_name" \
        -n "$KAFKA_NAMESPACE" \
        --for=condition=Ready \
        --timeout=60s || {
        log_error "Topic $topic_name 準備超時"
        return 1
    }
}

function send_test_messages() {
    local topic="$1"
    log_info "發送測試訊息到 topic: $topic"
    
    # 使用 kafka-producer pod 發送訊息
    local producer_pod="kafka-producer"
    if ! "$KUBECTL_BIN" get pod "$producer_pod" -n "$KAFKA_NAMESPACE" >/dev/null 2>&1; then
        log_error "找不到 kafka-producer pod，請先部署 Kafka producer"
        return 1
    fi
    
    # 逐條發送訊息
    for msg in "${TEST_MESSAGES[@]}"; do
        echo "$msg" | "$KUBECTL_BIN" exec -i "$producer_pod" -n "$KAFKA_NAMESPACE" -- \
            /opt/kafka/bin/kafka-console-producer.sh \
            --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" \
            --topic "$topic" 2>/dev/null || true
        sleep 0.5
    done
    
    log_info "已發送 ${#TEST_MESSAGES[@]} 條測試訊息"
    sleep 2
}

function consume_and_verify() {
    local topic="$1"
    local timeout="${2:-30}"
    log_info "從 topic $topic 讀取訊息並驗證..."
    
    local output_file=$(mktemp)
    trap "rm -f $output_file" EXIT
    
    # 使用 kafka-consumer pod 讀取訊息
    local consumer_pod="kafka-consumer"
    if ! "$KUBECTL_BIN" get pod "$consumer_pod" -n "$KAFKA_NAMESPACE" >/dev/null 2>&1; then
        log_error "找不到 kafka-consumer pod，請先部署 Kafka consumer"
        return 1
    fi
    
    log_info "從 output topic 讀取訊息（最多等待 ${timeout} 秒）..."
    "$KUBECTL_BIN" exec "$consumer_pod" -n "$KAFKA_NAMESPACE" -- \
        /opt/kafka/bin/kafka-console-consumer.sh \
        --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" \
        --topic "$topic" \
        --from-beginning \
        --max-messages "${#TEST_MESSAGES[@]}" \
        --timeout-ms $((timeout * 1000)) > "$output_file" 2>&1 || true
    
    local received_count=$(wc -l < "$output_file" | tr -d ' ')
    log_info "收到 $received_count 條訊息"
    
    if [[ $received_count -eq 0 ]]; then
        log_error "未收到任何訊息，請檢查 Flink 作業是否正常運行"
        return 1
    fi
    
    # 驗證每條訊息
    local success_count=0
    local line_num=0
    
    while IFS= read -r line; do
        [[ -z "$line" ]] && continue
        # 過濾掉 kafka-console-consumer 的統計訊息
        [[ "$line" =~ "Processed a total of" ]] && continue
        
        line_num=$((line_num + 1))
        
        # 移除可能的空白字元
        line=$(echo "$line" | tr -d '\r\n')
        
        # 檢查是否匹配預期結果
        local found=false
        for expected in "${EXPECTED_MASKED[@]}"; do
            if [[ "$line" == "$expected" ]]; then
                found=true
                success_count=$((success_count + 1))
                log_success "訊息 $line_num 驗證通過: $line"
                break
            fi
        done
        
        if [[ "$found" == false ]]; then
            log_error "訊息 $line_num 不符合預期: $line"
            log_info "預期結果之一應為: ${EXPECTED_MASKED[*]}"
        fi
    done < "$output_file"
    
    if [[ $success_count -eq ${#TEST_MESSAGES[@]} ]]; then
        log_success "所有 ${#TEST_MESSAGES[@]} 條訊息驗證通過！"
        return 0
    else
        log_error "只有 $success_count/${#TEST_MESSAGES[@]} 條訊息驗證通過"
        return 1
    fi
}

function check_flink_job() {
    log_info "檢查 Flink 作業狀態..."
    
    # 檢查 Flink JobManager 是否運行
    local jobmanager_pod=$("$KUBECTL_BIN" get pods -n "$FLINK_NAMESPACE" \
        -l app=flink,component=jobmanager \
        --field-selector=status.phase=Running \
        -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")
    
    if [[ -z "$jobmanager_pod" ]]; then
        log_error "Flink JobManager 未運行"
        return 1
    fi
    
    log_info "Flink JobManager 正在運行（pod: $jobmanager_pod）"
    
    # 檢查是否有 Flink 作業在運行（通過 REST API）
    local job_id=$("$KUBECTL_BIN" exec "$jobmanager_pod" -n "$FLINK_NAMESPACE" -- \
        curl -s http://localhost:8081/jobs | \
        grep -o '"id":"[^"]*"' | head -1 | cut -d'"' -f4 || echo "")
    
    if [[ -n "$job_id" ]]; then
        log_info "Flink 作業正在運行（Job ID: $job_id）"
        return 0
    else
        log_info "Flink 作業可能還在啟動中..."
        return 0
    fi
}

function main() {
    log_info "開始端到端測試：Flink 數字遮罩功能"
    
    ensure_kubectl
    
    # 步驟 1: 確保 Kafka topics 存在
    log_info "=== 步驟 1: 確保 Kafka topics 存在 ==="
    create_kafka_topic "$INPUT_TOPIC"
    create_kafka_topic "$OUTPUT_TOPIC"
    wait_for_topic "$INPUT_TOPIC"
    wait_for_topic "$OUTPUT_TOPIC"
    
    # 步驟 2: 部署 Flink 作業
    log_info "=== 步驟 2: 部署 Flink 作業 ==="
    if [[ -f "$SCRIPT_ROOT/scripts/deploy-flink.sh" ]]; then
        "$SCRIPT_ROOT/scripts/deploy-flink.sh" || {
            log_error "Flink 作業部署失敗"
            exit 1
        }
    else
        log_error "找不到 deploy-flink.sh 腳本"
        exit 1
    fi
    
    # 等待 Flink 作業啟動
    log_info "等待 Flink 作業啟動..."
    sleep 15
    
    if ! check_flink_job; then
        log_error "Flink 作業未正常啟動"
        exit 1
    fi
    
    # 步驟 3: 發送測試訊息
    log_info "=== 步驟 3: 發送測試訊息到 input topic ==="
    send_test_messages "$INPUT_TOPIC"
    
    # 步驟 4: 等待處理並驗證結果
    log_info "=== 步驟 4: 驗證輸出結果 ==="
    log_info "等待 Flink 處理訊息..."
    sleep 5
    
    if consume_and_verify "$OUTPUT_TOPIC" 30; then
        log_success "端到端測試通過！"
        exit 0
    else
        log_error "端到端測試失敗"
        exit 1
    fi
}

main "$@"

