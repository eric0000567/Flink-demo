#!/usr/bin/env bash
set -euo pipefail

NAMESPACE=${KAFKA_NAMESPACE:-kafka}
MESSAGE=${1:-"Hello from minikube kafka demo"}

if ! command -v kubectl >/dev/null 2>&1; then
  echo "[錯誤] 未找到 kubectl，請先安裝。" >&2
  exit 1
fi

kubectl wait pod/kafka-producer -n "$NAMESPACE" --for=condition=Ready --timeout=60s >/dev/null
kubectl wait pod/kafka-consumer -n "$NAMESPACE" --for=condition=Ready --timeout=60s >/dev/null

echo "[資訊] 傳送訊息: $MESSAGE"
kubectl exec -n "$NAMESPACE" kafka-producer -- bash -c \
  "printf '%s\n' \"$MESSAGE\" | kafka-console-producer.sh --broker-list demo-kafka-kafka-bootstrap:9092 --topic chat-messages" >/dev/null

sleep 2

echo "[資訊] 讀取 Consumer 最新訊息:"
kubectl logs -n "$NAMESPACE" kafka-consumer --tail=20
