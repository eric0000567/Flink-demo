# Kafka Consumer 修復與作業管理總結

## ✅ Kafka Consumer 已修復

Kafka consumer pod 已重新創建並運行正常：

```bash
kubectl get pods -n kafka | grep kafka-consumer
# 應該看到：kafka-consumer    1/1     Running   0          Xm
```

## 📋 當前狀態

### Kafka Pods
- ✅ `kafka-producer`: 運行中
- ✅ `kafka-consumer`: 運行中（已重新創建）

### Flink 作業狀態

目前有兩個 Flink 作業：

1. **數字遮罩作業** (`mask_numbers.py`)
   - 作業名稱: `kafka-number-masking`
   - 狀態: 已停止（因為沒有運行中的作業）
   - Output Topic: `flink-masked-output`

2. **文字處理作業** (`text_processor.py`) - 新作業
   - 作業名稱: `kafka-text-processor`
   - 功能: 數字遮罩 + 轉小寫 + 髒話過濾
   - Output Topic: `flink-processed-output`
   - 狀態: 正在提交中（安裝 Python 套件）

## 🔧 實用腳本

### 1. 確保 Kafka Pods 存在

```bash
./scripts/ensure-kafka-pods.sh
```

這個腳本會自動檢查並創建缺失的 kafka-producer 和 kafka-consumer pods。

### 2. 查看 Flink 作業狀態

```bash
./scripts/list-flink-jobs.sh
```

### 3. 停止 Flink 作業

```bash
# 停止數字遮罩作業
./scripts/stop-flink-job.sh kafka-number-masking

# 停止文字處理作業
./scripts/stop-flink-job.sh kafka-text-processor
```

## 🧪 測試新作業

### 等待作業提交完成

文字處理作業正在提交中，需要等待 Python 套件安裝完成（約 2-3 分鐘）。

檢查作業是否已提交：

```bash
./scripts/list-flink-jobs.sh
```

### 測試文字處理功能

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

**測試案例**：
- 輸入: `Hello123World FUCK`
- 預期輸出: `hello***world love`（數字遮罩 + 轉小寫 + 髒話過濾）

## 📝 作業功能對比

| 功能 | mask_numbers.py | text_processor.py |
|------|----------------|-------------------|
| 數字遮罩 | ✅ | ✅ |
| 轉小寫 | ❌ | ✅ |
| 髒話過濾 | ❌ | ✅ |
| Input Topic | flink-input | flink-input |
| Output Topic | flink-masked-output | flink-processed-output |
| Consumer Group | flink-mask-group | flink-text-processor-group |

## 🛠️ 故障排除

### 如果 Kafka Consumer 再次消失

```bash
# 快速修復
./scripts/ensure-kafka-pods.sh

# 或手動創建
kubectl apply -f k8s/kafka-consumer.yaml
kubectl wait --for=condition=Ready pod/kafka-consumer -n kafka --timeout=60s
```

### 如果作業沒有提交成功

```bash
# 查看提交 Pod 日誌
kubectl logs -n flink -l app=flink,component=submitter --tail=50

# 重新提交
./scripts/deploy-text-processor.sh
```

---

**提示**：使用 `./scripts/ensure-kafka-pods.sh` 可以確保 Kafka 工具 Pods 始終存在。

