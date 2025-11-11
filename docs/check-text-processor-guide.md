# 手動檢測文字處理作業指南

## 快速檢測（推薦）

使用自動檢測腳本：

```bash
./scripts/check-text-processor.sh
```

這個腳本會自動：
- ✅ 檢查作業是否運行
- ✅ 顯示作業詳細資訊
- ✅ 發送測試訊息
- ✅ 驗證處理結果

## 手動檢測步驟

### 步驟 1：檢查作業是否運行

```bash
# 方法 1：使用腳本
./scripts/list-flink-jobs.sh

# 方法 2：使用 REST API
kubectl exec -n flink flink-jobmanager-79d4c6c8cd-5dswd -- \
  curl -s http://localhost:8081/jobs | python3 -m json.tool
```

**預期輸出**：
```json
{
  "jobs": [
    {
      "id": "xxxxx",
      "name": "kafka-text-processor",
      "status": "RUNNING"
    }
  ]
}
```

### 步驟 2：查看作業詳細資訊

```bash
# 先獲取 Job ID
JOB_ID=$(kubectl exec -n flink flink-jobmanager-79d4c6c8cd-5dswd -- \
  curl -s http://localhost:8081/jobs | \
  python3 -c "import sys, json; data=json.load(sys.stdin); \
   print([j['id'] for j in data.get('jobs', []) if 'text-processor' in j.get('name', '').lower()][0] if data.get('jobs') else '')")

# 查看詳細資訊
kubectl exec -n flink flink-jobmanager-79d4c6c8cd-5dswd -- \
  curl -s http://localhost:8081/jobs/$JOB_ID | python3 -m json.tool
```

### 步驟 3：查看作業執行圖

```bash
# 轉發 Flink Web UI
kubectl port-forward -n flink svc/flink-jobmanager 8081:8081

# 瀏覽器開啟 http://localhost:8081
# 點擊作業名稱 → 查看 Execution Graph
```

### 步驟 4：測試作業功能

#### 測試案例 1：數字遮罩 + 轉小寫 + 髒話過濾

**終端 1：監控輸出**
```bash
kubectl exec -it -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-processed-output \
  --from-beginning
```

**終端 2：發送測試訊息**
```bash
kubectl exec -it kafka-producer -n kafka -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-input
```

**測試輸入**：
```
Hello123World FUCK
My phone is 0912345678 DAMN
Price: $99.99
```

**預期輸出**：
```
hello***world love
my phone is ********** darn
price: $**.**
```

#### 測試案例 2：快速單次測試

```bash
# 發送測試訊息
echo "Hello123World FUCK" | kubectl exec -i kafka-producer -n kafka -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-input

# 等待處理
sleep 3

# 讀取結果
kubectl exec -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-processed-output \
  --from-beginning \
  --max-messages 1 \
  --timeout-ms 5000
```

### 步驟 5：查看作業日誌

```bash
# TaskManager 日誌（實際執行處理的地方）
kubectl logs -n flink -l app=flink,component=taskmanager --tail=50

# JobManager 日誌
kubectl logs -n flink -l app=flink,component=jobmanager --tail=50

# 提交 Pod 日誌（如果還在運行）
kubectl logs -n flink -l app=flink,component=submitter --tail=50
```

### 步驟 6：查看作業指標

```bash
JOB_ID="your-job-id"

# 查看所有指標
kubectl exec -n flink flink-jobmanager-79d4c6c8cd-5dswd -- \
  curl -s http://localhost:8081/jobs/$JOB_ID/metrics | python3 -m json.tool

# 查看特定指標（例如：吞吐量）
kubectl exec -n flink flink-jobmanager-79d4c6c8cd-5dswd -- \
  curl -s "http://localhost:8081/jobs/$JOB_ID/metrics?get=numRecordsInPerSecond" | \
  python3 -m json.tool
```

## 檢測檢查清單

- [ ] 作業是否在運行？
  ```bash
  ./scripts/list-flink-jobs.sh | grep text-processor
  ```

- [ ] 作業狀態是否為 RUNNING？
  ```bash
  kubectl exec -n flink flink-jobmanager-79d4c6c8cd-5dswd -- \
    curl -s http://localhost:8081/jobs | \
    python3 -c "import sys, json; data=json.load(sys.stdin); \
     [print(f\"{j['name']}: {j['status']}\") for j in data.get('jobs', []) if 'text-processor' in j.get('name', '').lower()]"
  ```

- [ ] 能否發送訊息到 input topic？
  ```bash
  echo "Test123" | kubectl exec -i kafka-producer -n kafka -- \
    /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
    --topic flink-input
  ```

- [ ] 能否從 output topic 讀取結果？
  ```bash
  kubectl exec -n kafka kafka-consumer -- \
    /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
    --topic flink-processed-output \
    --from-beginning \
    --max-messages 1 \
    --timeout-ms 5000
  ```

- [ ] 處理結果是否正確？
  - 數字是否被遮罩？
  - 是否轉為小寫？
  - 髒話是否被過濾？

## 常見問題檢測

### 問題 1：作業未運行

**檢查步驟**：
```bash
# 1. 檢查提交 Pod 狀態
kubectl get pods -n flink -l app=flink,component=submitter

# 2. 查看提交日誌
kubectl logs -n flink -l app=flink,component=submitter --tail=100

# 3. 檢查是否有錯誤
kubectl logs -n flink -l app=flink,component=submitter | grep -i error
```

### 問題 2：作業運行但沒有輸出

**檢查步驟**：
```bash
# 1. 確認 input topic 有訊息
kubectl exec -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-input \
  --from-beginning \
  --max-messages 1 \
  --timeout-ms 5000

# 2. 檢查 TaskManager 日誌
kubectl logs -n flink -l app=flink,component=taskmanager --tail=100 | grep -i error

# 3. 檢查作業是否有異常
JOB_ID="your-job-id"
kubectl exec -n flink flink-jobmanager-79d4c6c8cd-5dswd -- \
  curl -s http://localhost:8081/jobs/$JOB_ID/exceptions | python3 -m json.tool
```

### 問題 3：處理結果不正確

**檢查步驟**：
```bash
# 1. 查看作業配置
kubectl get configmap flink-text-processor-job -n flink -o yaml

# 2. 確認處理邏輯
kubectl get configmap flink-text-processor-job -n flink -o jsonpath='{.data.text_processor\.py}' | grep -A 10 "def process_text"

# 3. 檢查髒話過濾字典
kubectl get configmap flink-text-processor-job -n flink -o jsonpath='{.data.text_processor\.py}' | grep -A 10 "PROFANITY_MAP"
```

## 實時監控

### 持續監控作業狀態

```bash
# 每 5 秒更新一次
watch -n 5 './scripts/list-flink-jobs.sh'
```

### 持續監控輸出

```bash
# 終端 1：持續監控 output topic
kubectl exec -it -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-processed-output \
  --from-beginning

# 終端 2：持續發送測試訊息
while true; do
  echo "Test$(date +%s) FUCK" | kubectl exec -i kafka-producer -n kafka -- \
    /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
    --topic flink-input
  sleep 5
done
```

## 完整檢測範例

```bash
#!/bin/bash
# 完整檢測流程

echo "=== 步驟 1: 檢查作業狀態 ==="
./scripts/list-flink-jobs.sh

echo ""
echo "=== 步驟 2: 發送測試訊息 ==="
echo "Hello123World FUCK" | kubectl exec -i kafka-producer -n kafka -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-input

echo ""
echo "=== 步驟 3: 讀取處理結果 ==="
sleep 3
kubectl exec -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-processed-output \
  --from-beginning \
  --max-messages 1 \
  --timeout-ms 5000

echo ""
echo "=== 步驟 4: 檢查作業指標 ==="
JOB_ID=$(kubectl exec -n flink flink-jobmanager-79d4c6c8cd-5dswd -- \
  curl -s http://localhost:8081/jobs | \
  python3 -c "import sys, json; data=json.load(sys.stdin); \
   print([j['id'] for j in data.get('jobs', []) if 'text-processor' in j.get('name', '').lower()][0] if data.get('jobs') else '')")

if [[ -n "$JOB_ID" ]]; then
  kubectl exec -n flink flink-jobmanager-79d4c6c8cd-5dswd -- \
    curl -s http://localhost:8081/jobs/$JOB_ID | \
    python3 -c "import sys, json; data=json.load(sys.stdin); \
     print(f\"狀態: {data.get('state', 'N/A')}\"); \
     print(f\"持續時間: {data.get('duration', 0) / 1000} 秒\")"
fi
```

---

**提示**：最簡單的方法是執行 `./scripts/check-text-processor.sh`，它會自動完成所有檢測步驟。

