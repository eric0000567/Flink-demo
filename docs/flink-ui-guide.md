# 訪問 Flink Web UI 指南

## 方法一：使用 kubectl port-forward（推薦）

這是最簡單的方法，適合本地開發和測試。

### 步驟 1：轉發 Flink Web UI 端口

```bash
kubectl port-forward -n flink svc/flink-jobmanager 8081:8081
```

或者直接轉發到 Pod：

```bash
kubectl port-forward -n flink flink-jobmanager-79d4c6c8cd-gd5mq 8081:8081
```

### 步驟 2：在瀏覽器中開啟

開啟瀏覽器，訪問：
```
http://localhost:8081
```

### 步驟 3：查看作業資訊

在 Flink Web UI 中，你可以：
- 查看運行中的作業列表
- 查看作業的詳細資訊（狀態、並行度、檢查點等）
- 查看作業的執行圖（Execution Graph）
- 查看 TaskManager 的資源使用情況
- 查看作業的日誌

### 停止 port-forward

按 `Ctrl+C` 停止端口轉發。

## 方法二：使用背景執行（可選）

如果想讓 port-forward 在背景運行：

```bash
# 在背景執行
kubectl port-forward -n flink svc/flink-jobmanager 8081:8081 > /dev/null 2>&1 &

# 查看進程
jobs

# 停止
kill %1
```

## 方法三：修改 Service 為 NodePort（適合長期訪問）

如果你想讓 Flink UI 可以從外部訪問，可以修改 Service：

```bash
# 修改 Service 為 NodePort
kubectl patch svc flink-jobmanager -n flink -p '{"spec":{"type":"NodePort"}}'

# 查看分配的端口
kubectl get svc flink-jobmanager -n flink

# 輸出範例：
# NAME              TYPE       CLUSTER-IP      EXTERNAL-IP   PORT(S)          AGE
# flink-jobmanager  NodePort   10.96.xxx.xxx   <none>        8081:3xxxx/TCP  Xh

# 然後訪問（Minikube）
minikube service flink-jobmanager -n flink --url
```

## 快速訪問腳本

創建一個便捷腳本：

```bash
#!/bin/bash
# scripts/open-flink-ui.sh

echo "正在啟動 Flink Web UI..."
echo "瀏覽器將自動開啟 http://localhost:8081"
echo ""
echo "按 Ctrl+C 停止端口轉發"
echo ""

# 轉發端口
kubectl port-forward -n flink svc/flink-jobmanager 8081:8081
```

使用方式：
```bash
chmod +x scripts/open-flink-ui.sh
./scripts/open-flink-ui.sh
```

## Flink Web UI 功能說明

### 1. Overview（概覽）
- 顯示 Flink 集群的整體狀態
- JobManager 和 TaskManager 的資訊
- 運行中的作業數量

### 2. Jobs（作業）
- 顯示所有作業（運行中、已完成、失敗）
- 點擊作業可以查看詳細資訊

### 3. Job Details（作業詳情）
- **Overview**：作業基本資訊、狀態、開始時間等
- **Timeline**：作業的時間線
- **Exceptions**：異常資訊
- **Checkpoints**：檢查點資訊
- **Backpressure**：背壓監控
- **Metrics**：各種指標
- **Configuration**：作業配置

### 4. Task Managers（任務管理器）
- 顯示所有 TaskManager
- 每個 TaskManager 的資源使用情況
- 運行的任務數量

### 5. Configuration（配置）
- Flink 集群的配置資訊

## 查看特定作業

### 通過 REST API 獲取作業 ID

```bash
# 獲取作業 ID
JOB_ID=$(kubectl exec -n flink flink-jobmanager-79d4c6c8cd-gd5mq -- \
  curl -s http://localhost:8081/jobs | \
  python3 -c "import sys, json; data=json.load(sys.stdin); \
   print(data['jobs'][0]['id'] if data.get('jobs') else '')")

echo "Job ID: $JOB_ID"

# 然後在瀏覽器中訪問
# http://localhost:8081/#/job/$JOB_ID/overview
```

### 直接訪問作業頁面

如果知道 Job ID（例如：`a672ce451f2f615d2a51d4a5f0aa0437`），可以直接訪問：

```
http://localhost:8081/#/job/a672ce451f2f615d2a51d4a5f0aa0437/overview
```

## 故障排除

### 問題 1：無法連接

**檢查步驟**：
```bash
# 1. 確認 Flink JobManager Pod 運行中
kubectl get pods -n flink -l app=flink,component=jobmanager

# 2. 確認 Service 存在
kubectl get svc -n flink flink-jobmanager

# 3. 測試端口是否可訪問
kubectl exec -n flink flink-jobmanager-79d4c6c8cd-gd5mq -- \
  curl -s http://localhost:8081 | head -20
```

### 問題 2：端口已被占用

**解決方案**：
```bash
# 使用其他端口
kubectl port-forward -n flink svc/flink-jobmanager 8082:8081

# 然後訪問 http://localhost:8082
```

### 問題 3：頁面載入緩慢

**可能原因**：
- 網絡延遲
- Flink 集群資源不足
- 作業數據量大

**解決方案**：
- 檢查 TaskManager 資源使用情況
- 查看作業的背壓情況
- 考慮增加 TaskManager 資源

## 實用技巧

### 1. 同時查看多個服務

```bash
# 終端 1：Flink UI
kubectl port-forward -n flink svc/flink-jobmanager 8081:8081

# 終端 2：Kafka（如果有 UI）
# kubectl port-forward -n kafka ...
```

### 2. 保存作業截圖

在 Flink UI 中：
- 點擊作業的 Execution Graph
- 可以查看完整的執行圖
- 使用瀏覽器的截圖功能保存

### 3. 監控作業指標

在作業詳情頁面的 **Metrics** 標籤：
- 查看吞吐量（Throughput）
- 查看延遲（Latency）
- 查看背壓（Backpressure）

---

**提示**：最簡單的方法就是執行 `kubectl port-forward -n flink svc/flink-jobmanager 8081:8081`，然後在瀏覽器開啟 `http://localhost:8081`。

