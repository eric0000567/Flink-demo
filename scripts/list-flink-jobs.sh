#!/usr/bin/env bash
# 查看 Flink 作業狀態腳本
set -euo pipefail

NAMESPACE="${FLINK_NAMESPACE:-flink}"

# 獲取 JobManager Pod
JOBMANAGER_POD=$(kubectl get pods -n "$NAMESPACE" -l app=flink,component=jobmanager -o jsonpath='{.items[0].metadata.name}')

if [[ -z "$JOBMANAGER_POD" ]]; then
    echo "錯誤: 找不到 Flink JobManager Pod"
    exit 1
fi

echo "=== Flink 作業狀態 ==="
echo ""

# 獲取所有作業
JOBS_JSON=$(kubectl exec -n "$NAMESPACE" "$JOBMANAGER_POD" -- curl -s http://localhost:8081/jobs 2>/dev/null)

echo "$JOBS_JSON" | python3 -c "
import sys, json
try:
    data = json.load(sys.stdin)
    jobs = data.get('jobs', [])
    if not jobs:
        print('目前沒有運行中的作業')
    else:
        print(f'運行中的作業數量: {len(jobs)}')
        print('')
        for i, job in enumerate(jobs, 1):
            job_id = job.get('id', 'N/A')
            job_name = job.get('name', 'N/A')
            status = job.get('status', 'N/A')
            start_time = job.get('start-time', 0)
            
            # 轉換時間戳為可讀格式
            if start_time > 0:
                from datetime import datetime
                start_time_str = datetime.fromtimestamp(start_time / 1000).strftime('%Y-%m-%d %H:%M:%S')
            else:
                start_time_str = 'N/A'
            
            print(f'{i}. 作業名稱: {job_name}')
            print(f'   Job ID: {job_id}')
            print(f'   狀態: {status}')
            print(f'   開始時間: {start_time_str}')
            print('')
except Exception as e:
    print(f'錯誤: {e}')
    print('原始 JSON:')
    print(sys.stdin.read())
"

echo "=== 查看詳細資訊 ==="
echo "使用以下命令查看特定作業的詳細資訊："
echo "  kubectl exec -n $NAMESPACE $JOBMANAGER_POD -- curl -s http://localhost:8081/jobs/<JOB_ID> | python3 -m json.tool"
echo ""
echo "=== 停止作業 ==="
echo "使用以下命令停止作業："
echo "  ./scripts/stop-flink-job.sh <job-name-or-id>"
echo ""
echo "範例："
echo "  ./scripts/stop-flink-job.sh kafka-number-masking"
echo "  ./scripts/stop-flink-job.sh a672ce451f2f615d2a51d4a5f0aa0437"

