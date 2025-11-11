# 重新提交文字處理作業指南

## ⚠️ 重要：不能直接 apply YAML 檔案

**原因**：`flink-text-processor-submit.yaml` 包含模板變數（如 `__KAFKA_BOOTSTRAP_SERVERS__`），需要先替換才能使用。

## ✅ 正確的重新提交方法

### 方法 1：使用部署腳本（推薦）

```bash
# 這會自動處理模板替換並提交作業
./scripts/deploy-text-processor.sh
```

這個腳本會：
1. 自動替換模板變數
2. 刪除舊的提交 Job（如果存在）
3. 創建新的提交 Job
4. 等待作業提交完成

### 方法 2：手動處理模板後 apply

如果需要手動操作：

```bash
# 1. 刪除舊的 Job
kubectl delete job/flink-text-processor-submit -n flink --ignore-not-found=true

# 2. 使用部署腳本（會處理模板）
./scripts/deploy-text-processor.sh

# 或手動替換模板變數後 apply
# （不推薦，容易出錯）
```

### 方法 3：如果作業已停止，只需重新提交

如果作業已經停止（CANCELED 或 FAILED），只需要重新提交：

```bash
# 檢查作業狀態
./scripts/list-flink-jobs.sh

# 如果作業已停止，重新提交
./scripts/deploy-text-processor.sh
```

## 🔄 重新提交流程

### 完整流程

```bash
# 步驟 1：停止舊作業（可選）
./scripts/stop-flink-job.sh kafka-text-processor

# 步驟 2：刪除舊的提交 Job
kubectl delete job/flink-text-processor-submit -n flink --ignore-not-found=true

# 步驟 3：重新提交
./scripts/deploy-text-processor.sh

# 步驟 4：等待作業提交完成（約 2-3 分鐘）
# 檢查狀態
./scripts/list-flink-jobs.sh
```

### 快速重新提交

```bash
# 一鍵重新提交（會自動處理所有步驟）
./scripts/deploy-text-processor.sh
```

## 📺 實時查看結果

**是的！** 文字處理作業完全支援使用兩個 Kafka 終端實時查看結果。

### 終端 1：監控 Output Topic（接收處理後的結果）

```bash
kubectl exec -it -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-processed-output \
  --from-beginning
```

### 終端 2：發送測試訊息到 Input Topic

```bash
kubectl exec -it kafka-producer -n kafka -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-input
```

### 使用範例

**終端 2 輸入**：
```
Hello123World FUCK
My phone is 0912345678 DAMN
Price: $99.99
Test456 SHIT
```

**終端 1 輸出**（即時顯示）：
```
hello***world love
my phone is ********** darn
price: $**.**
test*** shoot
```

## 🎯 功能驗證

文字處理作業會執行以下處理：

1. **數字遮罩**：`123` → `***`
2. **轉小寫**：`Hello` → `hello`
3. **髒話過濾**：`FUCK` → `love`, `DAMN` → `darn`, `SHIT` → `shoot`

### 測試案例

| 輸入 | 預期輸出 | 說明 |
|------|---------|------|
| `Hello123World FUCK` | `hello***world love` | 數字遮罩 + 轉小寫 + 髒話過濾 |
| `My phone is 0912345678 DAMN` | `my phone is ********** darn` | 電話號碼遮罩 + 轉小寫 + 髒話過濾 |
| `Price: $99.99` | `price: $**.**` | 價格遮罩 + 轉小寫 |
| `Test456 SHIT` | `test*** shoot` | 數字遮罩 + 轉小寫 + 髒話過濾 |

## 🔍 檢查作業狀態

### 快速檢查

```bash
# 檢查作業是否運行
./scripts/list-flink-jobs.sh

# 或使用檢測腳本
./scripts/check-text-processor.sh
```

### 查看作業詳細資訊

```bash
# 獲取 Job ID
JOB_ID=$(kubectl exec -n flink flink-jobmanager-79d4c6c8cd-5dswd -- \
  curl -s http://localhost:8081/jobs | \
  python3 -c "import sys, json; data=json.load(sys.stdin); \
   print([j['id'] for j in data.get('jobs', []) if 'text-processor' in j.get('name', '').lower()][0] if data.get('jobs') else '')")

# 查看詳細資訊
kubectl exec -n flink flink-jobmanager-79d4c6c8cd-5dswd -- \
  curl -s http://localhost:8081/jobs/$JOB_ID | python3 -m json.tool
```

## 📝 注意事項

### 1. 模板變數

YAML 檔案中的模板變數必須先替換：
- `__KAFKA_BOOTSTRAP_SERVERS__`
- `__KAFKA_INPUT_TOPIC__`
- `__KAFKA_OUTPUT_TOPIC__`
- `__KAFKA_GROUP_ID__`
- `__FLINK_PARALLELISM__`

**這就是為什麼不能直接 apply**，必須使用部署腳本。

### 2. 作業衝突

如果同一個作業已經在運行，重新提交可能會：
- 創建新的作業（如果使用不同的 consumer group）
- 或導致錯誤（如果使用相同的 consumer group）

**建議**：先停止舊作業，再重新提交。

### 3. Consumer Group

文字處理作業使用：
- Consumer Group: `flink-text-processor-group`
- Input Topic: `flink-input`
- Output Topic: `flink-processed-output`

如果有多個作業讀取同一個 input topic，確保使用不同的 consumer group。

## 🚀 快速參考

### 重新提交作業

```bash
# 推薦方法
./scripts/deploy-text-processor.sh

# 或手動步驟
kubectl delete job/flink-text-processor-submit -n flink --ignore-not-found=true
./scripts/deploy-text-processor.sh
```

### 實時監控

```bash
# 終端 1：監控輸出
kubectl exec -it -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-processed-output \
  --from-beginning

# 終端 2：發送輸入
kubectl exec -it kafka-producer -n kafka -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-input
```

---

**總結**：
- ❌ **不能**直接 `kubectl apply flink-text-processor-submit.yaml`（需要處理模板）
- ✅ **應該**使用 `./scripts/deploy-text-processor.sh`
- ✅ **可以**使用兩個 Kafka 終端實時查看結果

