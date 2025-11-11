# Flink 作業管理指南

## 查看運行中的作業

### 方法 1：使用腳本（推薦）

```bash
./scripts/list-flink-jobs.sh
```

會顯示：
- 作業名稱
- Job ID
- 狀態（RUNNING, FINISHED, CANCELED 等）
- 開始時間

### 方法 2：使用 REST API

```bash
# 獲取所有作業
kubectl exec -n flink flink-jobmanager-79d4c6c8cd-gd5mq -- \
  curl -s http://localhost:8081/jobs | python3 -m json.tool

# 獲取特定作業的詳細資訊
JOB_ID="your-job-id"
kubectl exec -n flink flink-jobmanager-79d4c6c8cd-gd5mq -- \
  curl -s http://localhost:8081/jobs/$JOB_ID | python3 -m json.tool
```

### 方法 3：使用 Flink Web UI

```bash
# 轉發端口
kubectl port-forward -n flink svc/flink-jobmanager 8081:8081

# 瀏覽器開啟 http://localhost:8081
# 點擊左側 "Jobs" 查看所有作業
```

## 停止 Flink 作業

### 方法 1：使用腳本（推薦）

```bash
# 通過作業名稱停止
./scripts/stop-flink-job.sh kafka-number-masking

# 或通過 Job ID 停止
./scripts/stop-flink-job.sh a672ce451f2f615d2a51d4a5f0aa0437
```

### 方法 2：使用 REST API

```bash
# 獲取 Job ID
JOB_ID=$(kubectl exec -n flink flink-jobmanager-79d4c6c8cd-gd5mq -- \
  curl -s http://localhost:8081/jobs | \
  python3 -c "import sys, json; data=json.load(sys.stdin); \
   print([j['id'] for j in data.get('jobs', []) if 'masking' in j.get('name', '').lower()][0] if data.get('jobs') else '')")

# 取消作業
kubectl exec -n flink flink-jobmanager-79d4c6c8cd-gd5mq -- \
  curl -X PATCH http://localhost:8081/jobs/$JOB_ID
```

### 方法 3：使用 Flink Web UI

1. 開啟 Flink Web UI: `http://localhost:8081`
2. 點擊左側 "Jobs"
3. 找到要停止的作業
4. 點擊作業名稱進入詳情頁
5. 點擊 "Cancel" 按鈕

## 停止特定作業範例

### 停止數字遮罩作業 (mask_numbers)

```bash
./scripts/stop-flink-job.sh kafka-number-masking
```

### 停止文字處理作業 (text_processor)

```bash
./scripts/stop-flink-job.sh kafka-text-processor
```

## 實時監控作業狀態

### 持續查看作業列表

```bash
# 每 5 秒更新一次
watch -n 5 './scripts/list-flink-jobs.sh'
```

### 監控特定作業的指標

```bash
JOB_ID="your-job-id"

# 查看作業的詳細指標
kubectl exec -n flink flink-jobmanager-79d4c6c8cd-gd5mq -- \
  curl -s http://localhost:8081/jobs/$JOB_ID/metrics | python3 -m json.tool
```

### 查看作業的執行圖

在 Flink Web UI 中：
1. 點擊作業名稱
2. 選擇 "Overview" 標籤
3. 點擊 "Execution Graph" 查看執行圖

## 作業狀態說明

- **RUNNING**: 作業正在運行
- **FINISHED**: 作業已完成（批處理作業）
- **CANCELED**: 作業已被取消
- **FAILED**: 作業執行失敗
- **RESTARTING**: 作業正在重啟
- **CREATED**: 作業已創建但尚未啟動
- **SUSPENDED**: 作業已暫停

## 常見問題

### Q1: 如何確認作業已停止？

```bash
# 方法 1：查看作業列表
./scripts/list-flink-jobs.sh

# 方法 2：檢查作業狀態
JOB_ID="your-job-id"
kubectl exec -n flink flink-jobmanager-79d4c6c8cd-gd5mq -- \
  curl -s http://localhost:8081/jobs/$JOB_ID | \
  python3 -c "import sys, json; print(json.load(sys.stdin).get('state', 'UNKNOWN'))"
```

### Q2: 停止作業後，提交 Pod 會怎樣？

提交 Pod（flink-*-submit）的狀態不會改變，因為它已經完成了提交任務。實際的作業運行在 Flink Session Cluster 中。

### Q3: 如何強制停止作業？

如果正常停止失敗，可以：

```bash
# 1. 刪除 Flink Session Cluster（會停止所有作業）
kubectl delete -f k8s/flink-session-cluster.yaml

# 2. 重啟 JobManager（會停止所有作業）
kubectl delete pod -n flink -l app=flink,component=jobmanager
```

### Q4: 如何同時運行多個作業？

可以同時運行多個作業，只要：
- 使用不同的 consumer group ID
- 使用不同的 output topics
- 確保 Flink 集群有足夠資源

範例：
```bash
# 作業 1：數字遮罩
KAFKA_OUTPUT_TOPIC=flink-masked-output KAFKA_GROUP_ID=flink-mask-group \
  ./scripts/deploy-flink.sh

# 作業 2：文字處理
KAFKA_OUTPUT_TOPIC=flink-processed-output KAFKA_GROUP_ID=flink-text-processor-group \
  ./scripts/deploy-text-processor.sh
```

## 實用命令速查

```bash
# 查看所有作業
./scripts/list-flink-jobs.sh

# 停止作業
./scripts/stop-flink-job.sh <job-name-or-id>

# 查看作業詳細資訊
JOB_ID="your-job-id"
kubectl exec -n flink flink-jobmanager-79d4c6c8cd-gd5mq -- \
  curl -s http://localhost:8081/jobs/$JOB_ID | python3 -m json.tool

# 查看作業的檢查點
kubectl exec -n flink flink-jobmanager-79d4c6c8cd-gd5mq -- \
  curl -s http://localhost:8081/jobs/$JOB_ID/checkpoints | python3 -m json.tool

# 查看作業的異常
kubectl exec -n flink flink-jobmanager-79d4c6c8cd-gd5mq -- \
  curl -s http://localhost:8081/jobs/$JOB_ID/exceptions | python3 -m json.tool
```

---

**提示**：使用 `./scripts/list-flink-jobs.sh` 可以快速查看所有運行中的作業及其狀態。

