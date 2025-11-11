# Flink 作業提交與運行機制說明

## 為什麼看不到 flink-mask-submit Pod？

### 原因說明

`flink-mask-submit` 是一個 **Kubernetes Job**，它的作用是**提交** Flink 作業到 Flink Session Cluster，而不是運行作業本身。

### 工作流程

```
1. flink-mask-submit Job (一次性任務)
   ↓
   執行: flink run -d -m flink-jobmanager:8081 -py mask_numbers.py
   ↓
   作業提交成功 → Job 完成 (Completed)
   ↓
   Pod 狀態: Completed (0/1) → 最終會被清理

2. Flink Session Cluster (持續運行)
   ├── JobManager Pod (持續運行)
   └── TaskManager Pod (持續運行)
       ↓
       實際執行流式處理作業
```

### 關鍵概念

#### 1. **提交階段**（flink-mask-submit Job）

- **作用**：將 Python 作業提交到 Flink Session Cluster
- **生命週期**：提交成功後立即完成
- **Pod 狀態**：`Completed` 或最終被刪除
- **類似**：就像你執行 `flink run` 命令，命令執行完就結束了

#### 2. **運行階段**（Flink Session Cluster）

- **作用**：實際執行流式處理作業
- **生命週期**：持續運行，直到手動停止
- **Pod 狀態**：`Running`
- **包含**：
  - `flink-jobmanager-xxx` Pod
  - `flink-taskmanager-xxx` Pod

## 檢查作業狀態

### 方法 1：查看 Flink Web UI

```bash
# 轉發 Flink Web UI 端口
kubectl port-forward -n flink svc/flink-jobmanager 8081:8081

# 瀏覽器開啟 http://localhost:8081
# 可以看到運行中的作業
```

### 方法 2：使用 REST API

```bash
# 查看所有運行中的作業
kubectl exec -n flink flink-jobmanager-79d4c6c8cd-gd5mq -- \
  curl -s http://localhost:8081/jobs | python3 -m json.tool

# 查看特定作業的詳細資訊
JOB_ID="a672ce451f2f615d2a51d4a5f0aa0437"
kubectl exec -n flink flink-jobmanager-79d4c6c8cd-gd5mq -- \
  curl -s http://localhost:8081/jobs/$JOB_ID | python3 -m json.tool
```

### 方法 3：查看 Flink Pods

```bash
# 查看所有 Flink 相關 Pods
kubectl get pods -n flink

# 應該看到：
# NAME                                 READY   STATUS    RESTARTS   AGE
# flink-jobmanager-xxx                 1/1     Running   0          Xh
# flink-taskmanager-xxx                1/1     Running   0          Xh
# flink-mask-submit-xxx                0/1     Completed 0          Xh  (可能已被清理)
```

## 為什麼使用 `-d` (detached) 模式？

在 `k8s/flink-submit-job.yaml` 中，我們使用了：

```bash
./bin/flink run -d -m flink-jobmanager:8081 ...
```

**`-d` 參數的作用**：
- **Detached 模式**：提交作業後立即返回，不等待作業完成
- 對於流式作業，這是必要的，因為流式作業永遠不會"完成"
- 如果不用 `-d`，`flink run` 命令會一直等待，導致 Pod 永遠不會完成

## 作業生命週期管理

### 提交作業

```bash
# 提交作業（創建 flink-mask-submit Job）
./scripts/deploy-flink.sh

# Job 執行流程：
# 1. Pod 啟動
# 2. 安裝 Python 和 PyFlink
# 3. 執行 flink run -d ...
# 4. 作業提交成功
# 5. Job 完成，Pod 狀態變為 Completed
```

### 查看運行中的作業

```bash
# 方法 1：通過 REST API
kubectl exec -n flink flink-jobmanager-79d4c6c8cd-gd5mq -- \
  curl -s http://localhost:8081/jobs | python3 -c \
  "import sys, json; data=json.load(sys.stdin); \
   [print(f\"Job ID: {j['id']}, Status: {j.get('status', 'N/A')}\") \
    for j in data.get('jobs', [])]"

# 方法 2：查看 JobManager 日誌
kubectl logs -n flink -l app=flink,component=jobmanager --tail=50

# 方法 3：查看 TaskManager 日誌（實際執行處理的地方）
kubectl logs -n flink -l app=flink,component=taskmanager --tail=50
```

### 停止作業

```bash
# 方法 1：通過 REST API 取消作業
JOB_ID="a672ce451f2f615d2a51d4a5f0aa0437"
kubectl exec -n flink flink-jobmanager-79d4c6c8cd-gd5mq -- \
  curl -X PATCH http://localhost:8081/jobs/$JOB_ID

# 方法 2：刪除 Flink Session Cluster（會停止所有作業）
kubectl delete -f k8s/flink-session-cluster.yaml
```

## 常見問題

### Q1: 為什麼 flink-mask-submit Pod 不見了？

**A**: 這是正常的！Kubernetes Job 完成後，Pod 可能會被自動清理（取決於配置）。作業已經提交到 Flink Session Cluster 中持續運行了。

### Q2: 如何確認作業還在運行？

**A**: 使用以下命令：

```bash
# 檢查 Flink 集群中的作業
kubectl exec -n flink flink-jobmanager-79d4c6c8cd-gd5mq -- \
  curl -s http://localhost:8081/jobs | python3 -m json.tool

# 或者發送測試訊息看是否能處理
echo "Test123" | kubectl exec -i kafka-producer -n kafka -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-input
```

### Q3: 如果作業失敗了怎麼辦？

**A**: 檢查 Flink 日誌：

```bash
# JobManager 日誌
kubectl logs -n flink -l app=flink,component=jobmanager --tail=100

# TaskManager 日誌
kubectl logs -n flink -l app=flink,component=taskmanager --tail=100
```

### Q4: 如何重新提交作業？

**A**: 如果作業停止了，重新執行部署腳本：

```bash
./scripts/deploy-flink.sh
```

## 總結

- ✅ **flink-mask-submit Pod 完成是正常的**：它的任務就是提交作業
- ✅ **實際處理在 Flink Session Cluster**：JobManager 和 TaskManager Pods 中
- ✅ **作業持續運行**：即使提交 Pod 已經完成
- ✅ **檢查作業狀態**：使用 REST API 或 Flink Web UI

這就是為什麼你看不到 flink-mask-submit Pod，但數字遮罩功能仍然正常工作的原因！

