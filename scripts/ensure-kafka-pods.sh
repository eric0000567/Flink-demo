#!/usr/bin/env bash
# 確保 Kafka Producer 和 Consumer Pods 存在
set -euo pipefail

KAFKA_NAMESPACE="${KAFKA_NAMESPACE:-kafka}"

echo "檢查 Kafka Producer 和 Consumer Pods..."

# 檢查並創建 kafka-producer
if ! kubectl get pod kafka-producer -n "$KAFKA_NAMESPACE" >/dev/null 2>&1; then
    echo "創建 kafka-producer pod..."
    kubectl apply -f k8s/kafka-producer.yaml
    kubectl wait --for=condition=Ready pod/kafka-producer -n "$KAFKA_NAMESPACE" --timeout=60s
    echo "✅ kafka-producer 已創建"
else
    echo "✅ kafka-producer 已存在"
fi

# 檢查並創建 kafka-consumer
if ! kubectl get pod kafka-consumer -n "$KAFKA_NAMESPACE" >/dev/null 2>&1; then
    echo "創建 kafka-consumer pod..."
    kubectl apply -f k8s/kafka-consumer.yaml
    kubectl wait --for=condition=Ready pod/kafka-consumer -n "$KAFKA_NAMESPACE" --timeout=60s
    echo "✅ kafka-consumer 已創建"
else
    echo "✅ kafka-consumer 已存在"
fi

echo ""
echo "所有 Kafka 工具 Pods 已就緒！"

