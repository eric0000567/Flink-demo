#!/usr/bin/env bash
# 停止 Flink 作業腳本
set -euo pipefail

NAMESPACE="${FLINK_NAMESPACE:-flink}"
JOB_NAME="${1:-}"

if [[ -z "$JOB_NAME" ]]; then
    echo "用法: $0 <job-name>"
    echo ""
    echo "可用的作業名稱："
    echo "  - kafka-number-masking (數字遮罩作業)"
    echo "  - kafka-text-processor (文字處理作業)"
    echo ""
    echo "或使用 Job ID："
    echo "  $0 <job-id>"
    exit 1
fi

# 獲取 JobManager Pod
JOBMANAGER_POD=$(kubectl get pods -n "$NAMESPACE" -l app=flink,component=jobmanager -o jsonpath='{.items[0].metadata.name}')

if [[ -z "$JOBMANAGER_POD" ]]; then
    echo "錯誤: 找不到 Flink JobManager Pod"
    exit 1
fi

echo "正在查找作業: $JOB_NAME"

# 獲取所有運行中的作業
JOBS_JSON=$(kubectl exec -n "$NAMESPACE" "$JOBMANAGER_POD" -- curl -s http://localhost:8081/jobs 2>/dev/null)

# 嘗試通過作業名稱查找
JOB_ID=$(echo "$JOBS_JSON" | python3 -c "
import sys, json
try:
    data = json.load(sys.stdin)
    for job in data.get('jobs', []):
        if job.get('name', '').lower() == '$JOB_NAME'.lower() or job.get('id', '') == '$JOB_NAME':
            print(job['id'])
            sys.exit(0)
except:
    pass
")

if [[ -z "$JOB_ID" ]]; then
    # 如果沒找到，嘗試直接使用輸入作為 Job ID
    JOB_ID="$JOB_NAME"
    echo "使用 Job ID: $JOB_ID"
else
    echo "找到作業，Job ID: $JOB_ID"
fi

# 取消作業
echo "正在取消作業 $JOB_ID..."
CANCEL_RESPONSE=$(kubectl exec -n "$NAMESPACE" "$JOBMANAGER_POD" -- \
    curl -s -X PATCH "http://localhost:8081/jobs/$JOB_ID" 2>/dev/null || echo "")

if [[ -n "$CANCEL_RESPONSE" ]]; then
    echo "作業取消請求已發送"
    echo "響應: $CANCEL_RESPONSE"
else
    echo "警告: 無法發送取消請求，作業可能已經停止或不存在"
fi

# 等待並檢查作業狀態
sleep 2
FINAL_STATUS=$(kubectl exec -n "$NAMESPACE" "$JOBMANAGER_POD" -- \
    curl -s "http://localhost:8081/jobs/$JOB_ID" 2>/dev/null | \
    python3 -c "import sys, json; data=json.load(sys.stdin); print(data.get('state', 'UNKNOWN'))" 2>/dev/null || echo "NOT_FOUND")

if [[ "$FINAL_STATUS" == "CANCELED" ]] || [[ "$FINAL_STATUS" == "FINISHED" ]] || [[ "$FINAL_STATUS" == "FAILED" ]]; then
    echo "✅ 作業已停止，最終狀態: $FINAL_STATUS"
else
    echo "⚠️  作業狀態: $FINAL_STATUS"
    echo "請檢查 Flink Web UI 確認作業狀態"
fi

