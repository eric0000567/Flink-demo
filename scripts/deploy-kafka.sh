#!/usr/bin/env bash
set -euo pipefail

SCRIPT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NAMESPACE=${KAFKA_NAMESPACE:-kafka}
STRIMZI_URL=${STRIMZI_URL:-https://strimzi.io/install/latest?namespace=${NAMESPACE}}

if ! command -v kubectl >/dev/null 2>&1; then
  echo "[錯誤] 未找到 kubectl，請先安裝。" >&2
  exit 1
fi

kubectl get namespace "$NAMESPACE" >/dev/null 2>&1 || kubectl create namespace "$NAMESPACE"

echo "[資訊] 安裝 / 更新 Strimzi Operator (${STRIMZI_URL})。"
kubectl apply -f "$STRIMZI_URL" -n "$NAMESPACE"

echo "[資訊] 等待 Strimzi Operator 就緒。"
kubectl wait deployment/strimzi-cluster-operator \
  -n "$NAMESPACE" \
  --for=condition=Available \
  --timeout=300s

echo "[資訊] 套用 Kafka 叢集與主題設定。"
kubectl apply -n "$NAMESPACE" -f "$SCRIPT_ROOT/k8s/kafka-single-node.yaml"

echo "[資訊] 等待 Kafka CR Ready。"
kubectl wait kafkas.kafka.strimzi.io/demo-kafka -n "$NAMESPACE" --for=condition=Ready --timeout=600s

echo "[資訊] 等待 Kafka Broker 與 Zookeeper Pod 就緒。"
kubectl wait pod -l strimzi.io/name=demo-kafka-kafka -n "$NAMESPACE" --for=condition=Ready --timeout=300s
kubectl wait pod -l strimzi.io/name=demo-kafka-zookeeper -n "$NAMESPACE" --for=condition=Ready --timeout=300s

echo "[資訊] 套用示範 Producer / Consumer Pod。"
kubectl apply -n "$NAMESPACE" -f "$SCRIPT_ROOT/k8s/kafka-producer.yaml"
kubectl apply -n "$NAMESPACE" -f "$SCRIPT_ROOT/k8s/kafka-consumer.yaml"

echo "[資訊] 等待 Producer / Consumer Pod 就緒。"
kubectl wait pod/kafka-producer -n "$NAMESPACE" --for=condition=Ready --timeout=180s
kubectl wait pod/kafka-consumer -n "$NAMESPACE" --for=condition=Ready --timeout=180s

echo "[完成] Kafka 示範環境已部署。"
