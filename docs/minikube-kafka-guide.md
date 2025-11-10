## Minikube Kafka 使用指南

### 預備條件
- macOS 或 Linux，已安裝 `minikube` 與 `kubectl`
- 建議 Minikube 資源：4 GB 記憶體、2 vCPU
- 專案根目錄：`/Users/eric/gitSource/flink-demo`

### 1. 啟動 Minikube
```bash
./scripts/setup-minikube.sh
```
- 若 Minikube 已啟動會自動跳過
- 指令同時啟用 `ingress` 外掛，方便後續擴充

### 2. 部署 Kafka 叢集
```bash
./scripts/deploy-kafka.sh
```
流程內容：
- 安裝最新 Strimzi Operator 至 `kafka` 命名空間
- 套用 `k8s/kafka-single-node.yaml` 建立 KRaft 單節點叢集 `demo-kafka` 與主題 `chat-messages`
- 套用 `k8s/kafka-producer.yaml`、`k8s/kafka-consumer.yaml` 啟動測試用 Pod

部署完成後檢查狀態：
```bash
kubectl get pods -n kafka
```
`demo-kafka-demo-kafka-single-0`、`kafka-producer`、`kafka-consumer` 皆應為 `Running`。

### 3. 煙霧測試（Producer → Consumer）
```bash
./scripts/kafka_smoke_test.py
```
- 檔案會等待 Producer / Consumer Pod Ready
- 產生 UUID 訊息並透過 `kafka-console-producer.sh` 寫入 `chat-messages`
- 於 Consumer Pod 啟動 `kafka-console-consumer.sh` 讀取，驗證訊息是否存在
- 成功時回傳 0 並顯示 `[成功] 成功收到訊息 ID: ...`
- 可自訂訊息內容：`./scripts/kafka_smoke_test.py "hello kafka demo"`

### 4. 手動互動（選擇性）
**Producer Pod 傳送訊息**
```bash
kubectl exec -n kafka -it kafka-producer -- bash
echo "manual msg" | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server demo-kafka-kafka-bootstrap:9092 --topic chat-messages
```

**Consumer Pod 讀取訊息**
```bash
kubectl exec -n kafka -it kafka-consumer -- bash
/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server demo-kafka-kafka-bootstrap:9092 --topic chat-messages --group demo-cli --auto-offset-reset=earliest
```

**Broker Pod 操作**
```bash
kubectl exec -n kafka -it demo-kafka-demo-kafka-single-0 -- bash
/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic chat-messages
```

### 5. 清理資源
```bash
kubectl delete -n kafka pod kafka-producer kafka-consumer
kubectl delete -n kafka kafka demo-kafka
kubectl delete -f https://strimzi.io/install/latest?namespace=kafka -n kafka
# 視需求停用或刪除 Minikube
# minikube stop
# minikube delete
```

### 常見問題
- **Kafka 版本錯誤**：Strimzi 0.46 以後僅支援 Kafka 4.x KRaft；確保 `k8s/kafka-single-node.yaml` 內含 `KafkaNodePool` 與 `metadataVersion` 設定。
- **找不到 CLI**：Producer / Consumer Pod 必須使用 `quay.io/strimzi/kafka:latest-kafka-4.1.0`，CLI 位於 `/opt/kafka/bin/`。
- **連線逾時**：確認 Pod 已 `Running` 且 `demo-kafka-kafka-bootstrap` 服務存在，必要時重新執行 `deploy-kafka.sh`。

如需擴充其他主題或整合應用程式，可在 `k8s/` 目錄新增對應 YAML 或調整現有腳本。

