# Minikube Kafka Chat Demo

此專案示範如何在本機 Minikube 上使用 Strimzi Operator（KRaft 模式）部署單節點 Kafka，並透過簡單的 Producer / Consumer Pod 體驗聊天訊息進出的底層流程。

## 前置需求

- macOS 或 Linux
- [Minikube](https://minikube.sigs.k8s.io/docs/start/) ≥ 1.32
- Docker 或其他 Minikube 支援的虛擬化後端
- `kubectl`

## 快速開始

```bash
# 啟動 Minikube（如已有執行會跳過）
./scripts/setup-minikube.sh

# 部署 Kafka 叢集與範例 Pod
./scripts/deploy-kafka.sh

# 傳送並檢視示範訊息（可帶自訂訊息）
./scripts/run-chat-test.sh "Hello Kafka"
```

## 清理

```bash
kubectl delete -n kafka pod kafka-producer kafka-consumer || true
kubectl delete -n kafka kafka demo-kafka || true
# 若要完全移除 Strimzi Operator
kubectl delete -f https://strimzi.io/install/latest?namespace=kafka -n kafka || true
# 視需求停用/刪除 Minikube
# minikube stop
# minikube delete
```

## 流程概覽

1. `setup-minikube.sh` 啟動 Minikube 並啟用 Ingress（供未來擴充使用）。
2. `deploy-kafka.sh` 安裝 Strimzi Operator、建立單節點 KRaft Kafka Broker 與 `chat-messages` 主題，並配置 Producer / Consumer Pod。
3. `run-chat-test.sh` 使用 `kafka-console-producer` 傳送訊息，再讀取 Consumer Pod 的最新日誌，模擬聊天訊息的傳遞。

歡迎依需求調整 Pod、Topic 或整合自訂服務。
