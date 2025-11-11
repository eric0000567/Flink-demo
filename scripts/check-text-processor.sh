#!/usr/bin/env bash
# 檢測文字處理作業狀態
set -euo pipefail

NAMESPACE="${FLINK_NAMESPACE:-flink}"
JOB_NAME="kafka-text-processor"

echo "=== 檢測文字處理作業狀態 ==="
echo ""

# 獲取 JobManager Pod
JOBMANAGER_POD=$(kubectl get pods -n "$NAMESPACE" -l app=flink,component=jobmanager -o jsonpath='{.items[0].metadata.name}')

if [[ -z "$JOBMANAGER_POD" ]]; then
    echo "❌ 錯誤: 找不到 Flink JobManager Pod"
    exit 1
fi

echo "✅ JobManager Pod: $JOBMANAGER_POD"
echo ""

# 獲取所有作業
echo "正在查詢運行中的作業..."
JOBS_JSON=$(kubectl exec -n "$NAMESPACE" "$JOBMANAGER_POD" -- curl -s http://localhost:8081/jobs 2>/dev/null)

# 查找文字處理作業
JOB_INFO=$(echo "$JOBS_JSON" | python3 -c "
import sys, json
try:
    data = json.load(sys.stdin)
    jobs = data.get('jobs', [])
    for job in jobs:
        if 'text-processor' in job.get('name', '').lower() or 'text-processor' in job.get('id', '').lower():
            print(f\"{job.get('id', 'N/A')}|{job.get('name', 'N/A')}|{job.get('status', 'N/A')}|{job.get('start-time', 0)}\")
            sys.exit(0)
    print('NOT_FOUND')
except Exception as e:
    print(f'ERROR: {e}')
")

if [[ "$JOB_INFO" == "NOT_FOUND" ]] || [[ "$JOB_INFO" == "ERROR"* ]]; then
    echo "❌ 文字處理作業未運行"
    echo ""
    echo "檢查提交 Pod 狀態..."
    SUBMIT_POD=$(kubectl get pods -n "$NAMESPACE" -l app=flink,component=submitter --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")
    
    if [[ -n "$SUBMIT_POD" ]]; then
        echo "⚠️  提交 Pod 仍在運行: $SUBMIT_POD"
        echo "   作業可能還在提交中，請稍候..."
        echo ""
        echo "查看提交日誌："
        echo "  kubectl logs -n $NAMESPACE $SUBMIT_POD --container=submit --tail=20"
    else
        echo "ℹ️  提交 Pod 已完成，但作業未運行"
        echo ""
        echo "可能的原因："
        echo "  1. 作業提交失敗"
        echo "  2. 作業已停止"
        echo ""
        echo "檢查提交日誌："
        echo "  kubectl logs -n $NAMESPACE -l app=flink,component=submitter --tail=50"
    fi
    exit 1
fi

# 解析作業資訊
IFS='|' read -r JOB_ID JOB_NAME JOB_STATUS START_TIME <<< "$JOB_INFO"

echo "✅ 找到文字處理作業！"
echo ""
echo "作業資訊："
echo "  Job ID: $JOB_ID"
echo "  作業名稱: $JOB_NAME"
echo "  狀態: $JOB_STATUS"
if [[ "$START_TIME" != "0" ]]; then
    START_TIME_STR=$(python3 -c "from datetime import datetime; print(datetime.fromtimestamp($START_TIME / 1000).strftime('%Y-%m-%d %H:%M:%S'))")
    echo "  開始時間: $START_TIME_STR"
fi
echo ""

# 獲取作業詳細資訊
echo "=== 作業詳細資訊 ==="
JOB_DETAILS=$(kubectl exec -n "$NAMESPACE" "$JOBMANAGER_POD" -- curl -s "http://localhost:8081/jobs/$JOB_ID" 2>/dev/null)

echo "$JOB_DETAILS" | python3 -c "
import sys, json
try:
    data = json.load(sys.stdin)
    print(f\"狀態: {data.get('state', 'N/A')}\")
    print(f\"開始時間: {data.get('start-time', 'N/A')}\")
    print(f\"結束時間: {data.get('end-time', 'N/A') or '運行中'}\")
    print(f\"持續時間: {data.get('duration', 'N/A')} ms\")
    
    vertices = data.get('vertices', [])
    if vertices:
        print(f\"\\n執行節點 ({len(vertices)} 個):\")
        for v in vertices:
            print(f\"  - {v.get('name', 'N/A')}: {v.get('status', 'N/A')}\")
except Exception as e:
    print(f'解析錯誤: {e}')
    print('原始 JSON:')
    print(sys.stdin.read())
"

echo ""
echo "=== 測試作業功能 ==="
echo "發送測試訊息到 input topic..."
echo ""

# 發送測試訊息
TEST_MSG="Hello123World FUCK"
echo "測試訊息: $TEST_MSG"
echo "$TEST_MSG" | kubectl exec -i kafka-producer -n kafka -- \
    /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
    --topic flink-input >/dev/null 2>&1 || {
    echo "❌ 發送訊息失敗"
    exit 1
}

echo "✅ 訊息已發送"
echo ""
echo "等待處理（3秒）..."
sleep 3

# 讀取輸出
echo "從 output topic 讀取結果..."
OUTPUT=$(kubectl exec -n kafka kafka-consumer -- \
    /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
    --topic flink-processed-output \
    --from-beginning \
    --max-messages 1 \
    --timeout-ms 5000 2>/dev/null | tail -1 | grep -v "Processed" || echo "")

if [[ -n "$OUTPUT" ]]; then
    echo "✅ 收到處理結果: $OUTPUT"
    echo ""
    echo "預期結果: hello***world love"
    echo "實際結果: $OUTPUT"
    echo ""
    if [[ "$OUTPUT" == "hello***world love" ]]; then
        echo "✅ 測試通過！作業功能正常"
    else
        echo "⚠️  結果不符合預期，請檢查作業邏輯"
    fi
else
    echo "❌ 未收到處理結果"
    echo ""
    echo "可能的原因："
    echo "  1. 作業處理延遲（請稍候再試）"
    echo "  2. 作業未正常運行"
    echo "  3. Output topic 配置錯誤"
fi

echo ""
echo "=== 查看作業日誌 ==="
echo "TaskManager 日誌："
echo "  kubectl logs -n $NAMESPACE -l app=flink,component=taskmanager --tail=50"
echo ""
echo "JobManager 日誌："
echo "  kubectl logs -n $NAMESPACE $JOBMANAGER_POD --tail=50"
echo ""
echo "=== 查看作業指標 ==="
echo "  kubectl exec -n $NAMESPACE $JOBMANAGER_POD -- curl -s http://localhost:8081/jobs/$JOB_ID/metrics | python3 -m json.tool"

