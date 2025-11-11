# 使用兩個終端即時監控 Flink 數字遮罩

## 方法：使用兩個終端視窗

這是最簡單直接的方法，適合快速測試和驗證。

### 終端 1：監控 Output Topic（接收處理後的結果）

```bash
kubectl exec -it -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-masked-output \
  --from-beginning
```

**說明**：
- `-it`：互動式終端
- `--from-beginning`：從頭開始讀取（可選，如果只想看新訊息可以移除）
- 這個終端會持續顯示從 output topic 收到的訊息

### 終端 2：發送測試訊息到 Input Topic

```bash
kubectl exec -it kafka-producer -n kafka -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-input
```

**說明**：
- `-it`：互動式終端
- 輸入訊息後按 Enter 發送
- 輸入 `Ctrl+C` 退出

## 使用範例

### 步驟 1：開啟終端 1（監控輸出）

```bash
# 終端 1
kubectl exec -it -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-masked-output \
  --from-beginning
```

**輸出範例**：
```
Hello***World
My phone number is **********
Price: $**.**
```

### 步驟 2：開啟終端 2（發送輸入）

```bash
# 終端 2
kubectl exec -it kafka-producer -n kafka -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-input
```

**輸入範例**：
```
>Hello123World
>My phone number is 0912345678
>Price: $99.99
```

### 步驟 3：觀察結果

在終端 1 中，你會立即看到處理後的結果：
```
Hello***World
My phone number is **********
Price: $**.**
```

## 進階選項

### 只監控新訊息（不從頭讀取）

如果不想看到舊訊息，移除 `--from-beginning`：

```bash
kubectl exec -it -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-masked-output
```

### 限制讀取訊息數量

```bash
kubectl exec -it -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-masked-output \
  --from-beginning \
  --max-messages 10
```

### 設定超時時間

```bash
kubectl exec -it -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-masked-output \
  --from-beginning \
  --timeout-ms 30000
```

## 測試案例

### 測試 1：基本數字遮罩

**終端 2 輸入**：
```
Hello123World
```

**終端 1 預期輸出**：
```
Hello***World
```

### 測試 2：電話號碼

**終端 2 輸入**：
```
My phone is 0912345678
```

**終端 1 預期輸出**：
```
My phone is **********
```

### 測試 3：價格

**終端 2 輸入**：
```
Price: $99.99
```

**終端 1 預期輸出**：
```
Price: $**.**
```

## 注意事項

1. **處理延遲**：通常訊息處理需要 1-3 秒，請稍等片刻
2. **Flink 作業狀態**：確保 Flink 作業正在運行
   ```bash
   kubectl exec -n flink flink-jobmanager-79d4c6c8cd-gd5mq -- \
     curl -s http://localhost:8081/jobs | python3 -m json.tool
   ```
3. **Topics 存在**：確保 topics 已建立
   ```bash
   kubectl get kafkatopic -n kafka | grep flink
   ```

## 故障排除

### 問題：終端 1 沒有收到訊息

**檢查步驟**：
1. 確認 Flink 作業正在運行
2. 檢查 Flink TaskManager 日誌
   ```bash
   kubectl logs -n flink -l app=flink,component=taskmanager --tail=50
   ```
3. 確認訊息已發送到 input topic
   ```bash
   kubectl exec -n kafka kafka-consumer -- \
     /opt/kafka/bin/kafka-console-consumer.sh \
     --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
     --topic flink-input \
     --from-beginning \
     --max-messages 1 \
     --timeout-ms 5000
   ```

### 問題：終端 2 無法發送訊息

**檢查步驟**：
1. 確認 kafka-producer pod 運行中
   ```bash
   kubectl get pod kafka-producer -n kafka
   ```
2. 確認 topic 存在
   ```bash
   kubectl get kafkatopic flink-input -n kafka
   ```

---

**提示**：這個方法最適合快速測試和驗證。如果需要更進階的功能（如彩色輸出、自動發送等），可以使用 `./scripts/monitor-interactive.sh`。

