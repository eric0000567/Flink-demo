# Flink 數字遮罩功能 - 手動操作測試手冊

## 目錄

- [概述](#概述)
- [前置條件](#前置條件)
- [環境準備](#環境準備)
- [部署步驟](#部署步驟)
- [手動測試步驟](#手動測試步驟)
- [自動化測試](#自動化測試)
- [驗證結果](#驗證結果)
- [故障排除](#故障排除)
- [清理資源](#清理資源)

## 概述

本手冊說明如何手動測試 Flink 數字遮罩功能。該功能從 Kafka 讀取即時資料，將文字中的數字替換為 `*`，然後將處理後的結果寫回 Kafka。

### 系統架構

```
Kafka Input Topic (flink-input)
    ↓
Flink 流式處理（數字遮罩）
    ↓
Kafka Output Topic (flink-masked-output)
```

## 前置條件

### 1. 系統要求

- Kubernetes 集群（Minikube 或其他）
- `kubectl` 已安裝並配置
- 網路連線（用於下載 Docker 映像和 JAR 檔案）

### 2. 檢查 Kubernetes 環境

```bash
# 檢查 kubectl 連線
kubectl cluster-info

# 檢查節點狀態
kubectl get nodes
```

### 3. 確認 Kafka 集群運行

```bash
# 檢查 Kafka namespace
kubectl get namespace kafka

# 檢查 Kafka pods
kubectl get pods -n kafka

# 應該看到類似以下輸出：
# NAME                          READY   STATUS    RESTARTS   AGE
# demo-kafka-controller-0        1/1     Running   0          Xm
# demo-kafka-broker-0            1/1     Running   0          Xm
```

如果 Kafka 尚未部署，請先執行：

```bash
./scripts/deploy-kafka.sh
```

## 環境準備

### 1. 確保 Kafka Producer 和 Consumer Pods 存在

```bash
# 部署 Kafka Producer Pod（用於發送測試訊息）
kubectl apply -f k8s/kafka-producer.yaml

# 部署 Kafka Consumer Pod（用於讀取結果）
kubectl apply -f k8s/kafka-consumer.yaml

# 等待 Pods 就緒
kubectl wait --for=condition=Ready pod/kafka-producer -n kafka --timeout=60s
kubectl wait --for=condition=Ready pod/kafka-consumer -n kafka --timeout=60s
```

### 2. 建立 Kafka Topics

```bash
# 建立輸入 topic
kubectl apply -f - <<EOF
apiVersion: kafka.strimzi.io/v1beta2
kind: KafkaTopic
metadata:
  name: flink-input
  namespace: kafka
  labels:
    strimzi.io/cluster: demo-kafka
spec:
  partitions: 1
  replicas: 1
EOF

# 建立輸出 topic
kubectl apply -f - <<EOF
apiVersion: kafka.strimzi.io/v1beta2
kind: KafkaTopic
metadata:
  name: flink-masked-output
  namespace: kafka
  labels:
    strimzi.io/cluster: demo-kafka
spec:
  partitions: 1
  replicas: 1
EOF

# 等待 Topics 就緒
kubectl wait kafkatopic/flink-input kafkatopic/flink-masked-output \
  -n kafka --for=condition=Ready --timeout=60s
```

### 3. 驗證 Topics 建立成功

```bash
# 列出所有 topics
kubectl get kafkatopic -n kafka

# 應該看到：
# NAME                  CLUSTER      PARTITIONS   REPLICATION FACTOR   READY
# flink-input           demo-kafka   1            1                    True
# flink-masked-output   demo-kafka   1            1                    True
```

## 部署步驟

### 1. 部署 Flink Session Cluster 和作業

```bash
# 執行部署腳本
./scripts/deploy-flink.sh
```

部署腳本會執行以下操作：
- 建立或更新 `flink` namespace
- 建立 Flink 作業的 ConfigMap
- 建立 Flink 設定檔的 ConfigMap
- 部署 Flink JobManager 和 TaskManager
- 提交 Flink 數字遮罩作業

### 2. 檢查部署狀態

```bash
# 檢查 Flink namespace 中的 Pods
kubectl get pods -n flink

# 應該看到：
# NAME                                 READY   STATUS    RESTARTS   AGE
# flink-jobmanager-xxxxx-xxxxx         1/1     Running   0          Xm
# flink-taskmanager-xxxxx-xxxxx        1/1     Running   0          Xm
# flink-mask-submit-xxxxx              1/1     Running   0          Xm
```

### 3. 驗證 Flink 作業已提交

```bash
# 檢查作業提交 Pod 的日誌
kubectl logs -n flink -l app=flink,component=submitter --tail=20

# 應該看到類似：
# Job has been submitted with JobID xxxxx
```

### 4. 檢查 Flink Web UI（可選）

```bash
# 轉發 Flink Web UI 端口
kubectl port-forward -n flink svc/flink-jobmanager 8081:8081

# 在瀏覽器中開啟 http://localhost:8081
# 應該能看到運行的作業
```

## 手動測試步驟

### 測試案例 1: 基本數字遮罩

**測試訊息**: `Hello123World`

**預期結果**: `Hello***World`

**操作步驟**:

```bash
# 1. 發送測試訊息到 input topic
echo "Hello123World" | kubectl exec -i kafka-producer -n kafka -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-input

# 2. 等待處理（約 2-3 秒）
sleep 3

# 3. 從 output topic 讀取結果
kubectl exec -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-masked-output \
  --from-beginning \
  --max-messages 1 \
  --timeout-ms 5000
```

### 測試案例 2: 電話號碼遮罩

**測試訊息**: `My phone number is 0912345678`

**預期結果**: `My phone number is **********`

**操作步驟**:

```bash
echo "My phone number is 0912345678" | kubectl exec -i kafka-producer -n kafka -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-input

sleep 3

kubectl exec -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-masked-output \
  --from-beginning \
  --max-messages 1 \
  --timeout-ms 5000
```

### 測試案例 3: 價格遮罩

**測試訊息**: `Price: $99.99`

**預期結果**: `Price: $**.**`

**操作步驟**:

```bash
echo "Price: \$99.99" | kubectl exec -i kafka-producer -n kafka -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-input

sleep 3

kubectl exec -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-masked-output \
  --from-beginning \
  --max-messages 1 \
  --timeout-ms 5000
```

### 測試案例 4: 訂單 ID 遮罩

**測試訊息**: `Order ID: 12345`

**預期結果**: `Order ID: *****`

**操作步驟**:

```bash
echo "Order ID: 12345" | kubectl exec -i kafka-producer -n kafka -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-input

sleep 3

kubectl exec -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-masked-output \
  --from-beginning \
  --max-messages 1 \
  --timeout-ms 5000
```

### 測試案例 5: 批量測試

**操作步驟**:

```bash
# 發送多條測試訊息
for msg in "Hello123World" "My phone number is 0912345678" "Price: \$99.99" "Order ID: 12345" "Test message with 456 numbers"; do
  echo "$msg" | kubectl exec -i kafka-producer -n kafka -- \
    /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
    --topic flink-input
  sleep 1
done

# 等待處理
sleep 5

# 讀取所有結果
kubectl exec -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-masked-output \
  --from-beginning \
  --max-messages 5 \
  --timeout-ms 10000
```

**預期結果**:
```
Hello***World
My phone number is **********
Price: $**.**
Order ID: *****
Test message with *** numbers
```

## 自動化測試

### 執行端到端自動化測試

```bash
# 執行完整的端到端測試腳本
./scripts/test-mask-e2e.sh
```

測試腳本會自動執行：
1. 檢查並建立 Kafka topics
2. 部署 Flink 作業
3. 發送測試訊息
4. 驗證輸出結果

### 測試腳本輸出範例

```
[資訊] 開始端到端測試：Flink 數字遮罩功能
[資訊] === 步驟 1: 確保 Kafka topics 存在 ===
[資訊] 檢查 Kafka topic: flink-input
[資訊] 建立 Kafka topic: flink-input
[資訊] === 步驟 2: 部署 Flink 作業 ===
[資訊] === 步驟 3: 發送測試訊息到 input topic ===
[資訊] 已發送 5 條測試訊息
[資訊] === 步驟 4: 驗證輸出結果 ===
[成功] 訊息 1 驗證通過: Hello***World
[成功] 訊息 2 驗證通過: My phone number is **********
[成功] 訊息 3 驗證通過: Price: *.**
[成功] 訊息 4 驗證通過: Order ID: *****
[成功] 訊息 5 驗證通過: Test message with *** numbers
[成功] 所有 5 條訊息驗證通過！
[成功] 端到端測試通過！
```

## 驗證結果

### 1. 檢查 Flink 作業狀態

```bash
# 查看 Flink JobManager 日誌
kubectl logs -n flink -l app=flink,component=jobmanager --tail=50

# 查看 Flink TaskManager 日誌
kubectl logs -n flink -l app=flink,component=taskmanager --tail=50

# 查看作業提交日誌
kubectl logs -n flink -l app=flink,component=submitter --tail=50
```

### 2. 檢查 Kafka Topics 訊息

```bash
# 查看 input topic 的訊息數量
kubectl exec -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-input \
  --from-beginning \
  --timeout-ms 1000 | wc -l

# 查看 output topic 的訊息數量
kubectl exec -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-masked-output \
  --from-beginning \
  --timeout-ms 1000 | wc -l
```

### 3. 即時監控輸出

```bash
# 在一個終端視窗中持續監聽 output topic
kubectl exec -it -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-masked-output \
  --from-beginning

# 在另一個終端視窗中發送測試訊息
echo "Test123" | kubectl exec -i kafka-producer -n kafka -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-input
```

## 故障排除

### 問題 1: Flink 作業提交失敗

**症狀**: `flink-mask-submit` Pod 狀態為 `Error`

**檢查步驟**:

```bash
# 查看錯誤日誌
kubectl logs -n flink -l app=flink,component=submitter --tail=100

# 常見錯誤：
# 1. Kafka topic 不存在
#    解決方案：確保 topics 已建立
# 2. Python 模組導入錯誤
#    解決方案：檢查 mask_numbers.py 的導入語句
# 3. Kafka 連線失敗
#    解決方案：檢查 KAFKA_BOOTSTRAP_SERVERS 環境變數
```

### 問題 2: 沒有收到輸出訊息

**檢查步驟**:

```bash
# 1. 確認 Flink 作業正在運行
kubectl get pods -n flink -l app=flink,component=submitter

# 2. 檢查 Flink JobManager 是否有運行中的作業
kubectl exec -n flink -l app=flink,component=jobmanager -- \
  curl -s http://localhost:8081/jobs

# 3. 檢查 input topic 是否有訊息
kubectl exec -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-input \
  --from-beginning \
  --max-messages 1 \
  --timeout-ms 5000

# 4. 檢查 Flink TaskManager 日誌是否有錯誤
kubectl logs -n flink -l app=flink,component=taskmanager --tail=100 | grep -i error
```

### 問題 3: 數字遮罩不正確

**檢查步驟**:

```bash
# 1. 確認 mask_numbers.py 已正確更新到 ConfigMap
kubectl get configmap flink-mask-job -n flink -o yaml

# 2. 重新部署作業
kubectl delete job/flink-mask-submit -n flink
./scripts/deploy-flink.sh
```

### 問題 4: Kafka 連線問題

**檢查步驟**:

```bash
# 1. 確認 Kafka bootstrap servers 正確
kubectl get pods -n kafka | grep kafka-bootstrap

# 2. 測試 Kafka 連線
kubectl exec -n kafka kafka-producer -- \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --list

# 3. 檢查 Flink Pods 是否能連接到 Kafka
kubectl exec -n flink -l app=flink,component=taskmanager -- \
  curl -s demo-kafka-kafka-bootstrap.kafka:9092 || echo "連線失敗"
```

### 問題 5: Pod 無法啟動

**檢查步驟**:

```bash
# 1. 查看 Pod 詳細狀態
kubectl describe pod <pod-name> -n flink

# 2. 查看事件
kubectl get events -n flink --sort-by='.lastTimestamp'

# 3. 檢查資源限制
kubectl top pods -n flink
```

## 清理資源

### 1. 刪除 Flink 作業

```bash
# 刪除 Flink 提交作業
kubectl delete job/flink-mask-submit -n flink

# 刪除 Flink Session Cluster
kubectl delete -f k8s/flink-session-cluster.yaml
```

### 2. 刪除 Kafka Topics

```bash
kubectl delete kafkatopic/flink-input kafkatopic/flink-masked-output -n kafka
```

### 3. 刪除 ConfigMaps

```bash
kubectl delete configmap flink-mask-job flink-conf -n flink
```

### 4. 完全清理（可選）

```bash
# 刪除整個 flink namespace
kubectl delete namespace flink

# 刪除 Kafka Producer/Consumer Pods
kubectl delete pod/kafka-producer pod/kafka-consumer -n kafka
```

## 附錄

### A. 環境變數配置

可以透過環境變數自訂配置：

```bash
export KAFKA_BOOTSTRAP_SERVERS="demo-kafka-kafka-bootstrap.kafka:9092"
export KAFKA_INPUT_TOPIC="flink-input"
export KAFKA_OUTPUT_TOPIC="flink-masked-output"
export KAFKA_GROUP_ID="flink-mask-group"
export FLINK_PARALLELISM="1"

./scripts/deploy-flink.sh
```

### B. 常用命令速查

```bash
# 查看所有 Flink Pods
kubectl get pods -n flink

# 查看 Flink 作業日誌
kubectl logs -n flink -l app=flink,component=submitter

# 查看 Flink JobManager 日誌
kubectl logs -n flink -l app=flink,component=jobmanager

# 查看 Flink TaskManager 日誌
kubectl logs -n flink -l app=flink,component=taskmanager

# 發送測試訊息
echo "Test123" | kubectl exec -i kafka-producer -n kafka -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-input

# 讀取結果
kubectl exec -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-masked-output \
  --from-beginning \
  --max-messages 1
```

### C. 測試檢查清單

- [ ] Kafka 集群運行正常
- [ ] Kafka topics 已建立
- [ ] Kafka Producer/Consumer Pods 就緒
- [ ] Flink JobManager 運行正常
- [ ] Flink TaskManager 運行正常
- [ ] Flink 作業已提交
- [ ] 測試訊息能成功發送到 input topic
- [ ] 輸出 topic 能收到遮罩後的訊息
- [ ] 數字遮罩結果正確

---

**最後更新**: 2025-11-10  
**版本**: 1.0

