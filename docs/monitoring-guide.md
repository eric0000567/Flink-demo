# Flink 數字遮罩即時監控指南

本指南提供多種方法來同時監控 Kafka input 和 output topics，讓您能夠直觀地看到輸入內容被即時處理後顯示。

## 方法一：使用互動式監控腳本（推薦）

這是最簡單的方法，在一個終端中同時顯示輸入和輸出，並可以直接輸入測試訊息。

### 使用步驟

```bash
# 執行互動式監控腳本
./scripts/monitor-interactive.sh
```

### 功能特點

- ✅ 同時顯示 input 和 output topics
- ✅ 可以直接輸入訊息發送到 input topic
- ✅ 即時顯示處理後的結果
- ✅ 支援清空畫面 (`clear`)
- ✅ 彩色輸出，易於區分

### 使用範例

```bash
$ ./scripts/monitor-interactive.sh

╔════════════════════════════════════════════════════════╗
║     Flink 數字遮罩即時監控與測試工具                  ║
╚════════════════════════════════════════════════════════╝

Input Topic:  flink-input
Output Topic: flink-masked-output

[輸入訊息] Hello123World
[INPUT]  Hello123World
[OUTPUT] Hello***World
[輸入訊息] My phone is 0912345678
[INPUT]  My phone is 0912345678
[OUTPUT] My phone is **********
```

## 方法二：使用 tmux 分割視窗（適合進階用戶）

使用 tmux 將終端分割為上下兩個視窗，分別監控 input 和 output。

### 前置要求

```bash
# macOS
brew install tmux

# Linux
sudo apt-get install tmux
```

### 使用步驟

```bash
# 執行 tmux 監控腳本
./scripts/monitor-topics-tmux.sh
```

### 功能特點

- ✅ 上下分割視窗，清晰分離
- ✅ 可以獨立滾動查看歷史訊息
- ✅ 適合長時間監控

### tmux 快捷鍵

- `Ctrl+B` 然後 `↑/↓`: 切換視窗
- `Ctrl+B` 然後 `D`: 分離 session（保持運行）
- `Ctrl+B` 然後 `X`: 關閉 session
- `tmux attach -t flink-monitor`: 重新連接

## 方法三：使用基本監控腳本

同時監控兩個 topics，但不支援互動輸入。

```bash
./scripts/monitor-topics.sh
```

## 方法四：手動使用兩個終端（最簡單）

### 終端 1：監控 Output Topic

```bash
kubectl exec -it -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-masked-output \
  --from-beginning
```

### 終端 2：發送測試訊息到 Input Topic

```bash
# 方法 A: 逐條發送
echo "Hello123World" | kubectl exec -i kafka-producer -n kafka -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-input

# 方法 B: 互動式輸入
kubectl exec -it kafka-producer -n kafka -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-input
```

## 方法五：使用 watch 命令監控（查看最新訊息）

```bash
# 在一個終端查看 output topic 的最新訊息
watch -n 1 'kubectl exec -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-masked-output \
  --from-beginning \
  --max-messages 5 \
  --timeout-ms 1000 2>/dev/null | tail -5'
```

## 推薦使用場景

| 場景 | 推薦方法 |
|------|---------|
| 快速測試和驗證 | 方法一：互動式監控腳本 |
| 長時間監控 | 方法二：tmux 分割視窗 |
| 簡單查看 | 方法四：兩個終端 |
| 自動化測試 | 方法三：基本監控腳本 |

## 測試範例

### 測試案例 1: 基本數字遮罩

**終端 1（監控 output）**:
```bash
./scripts/monitor-interactive.sh
```

**輸入測試訊息**:
```
Hello123World
```

**預期輸出**:
```
[INPUT]  Hello123World
[OUTPUT] Hello***World
```

### 測試案例 2: 電話號碼

**輸入**:
```
My phone number is 0912345678
```

**預期輸出**:
```
[INPUT]  My phone number is 0912345678
[OUTPUT] My phone number is **********
```

### 測試案例 3: 價格

**輸入**:
```
Price: $99.99
```

**預期輸出**:
```
[INPUT]  Price: $99.99
[OUTPUT] Price: $**.**
```

## 故障排除

### 問題 1: 看不到 output 訊息

**檢查步驟**:
```bash
# 1. 確認 Flink 作業正在運行
kubectl get pods -n flink -l app=flink,component=submitter

# 2. 檢查 Flink TaskManager 日誌
kubectl logs -n flink -l app=flink,component=taskmanager --tail=50

# 3. 確認 topics 存在
kubectl get kafkatopic -n kafka | grep flink
```

### 問題 2: 發送訊息失敗

**檢查步驟**:
```bash
# 1. 確認 kafka-producer pod 運行中
kubectl get pod kafka-producer -n kafka

# 2. 測試 Kafka 連線
kubectl exec -n kafka kafka-producer -- \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --list
```

### 問題 3: tmux 無法啟動

**解決方案**:
```bash
# 安裝 tmux
# macOS
brew install tmux

# Linux
sudo apt-get install tmux

# 或使用其他方法（方法一或方法四）
```

## 進階技巧

### 1. 同時監控多個 topics

修改腳本中的 `INPUT_TOPIC` 和 `OUTPUT_TOPIC` 環境變數：

```bash
KAFKA_INPUT_TOPIC=my-input-topic \
KAFKA_OUTPUT_TOPIC=my-output-topic \
./scripts/monitor-interactive.sh
```

### 2. 記錄監控日誌

```bash
# 將輸出保存到檔案
./scripts/monitor-interactive.sh 2>&1 | tee monitor.log
```

### 3. 使用 jq 格式化 JSON 輸出（如果輸出是 JSON）

```bash
kubectl exec -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-masked-output \
  --from-beginning | jq .
```

---

**提示**: 推薦使用**方法一（互動式監控腳本）**，它提供了最佳的使用體驗，同時顯示輸入和輸出，並支援直接輸入測試訊息。

