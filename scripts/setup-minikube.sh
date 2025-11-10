#!/usr/bin/env bash
set -euo pipefail

MEMORY=
if ! command -v minikube >/dev/null 2>&1; then
  echo "[錯誤] 未找到 minikube，請先安裝。" >&2
  exit 1
fi

MINIKUBE_PROFILE=${MINIKUBE_PROFILE:-minikube}

if ! minikube status -p "$MINIKUBE_PROFILE" >/dev/null 2>&1; then
  echo "[資訊] 啟動 Minikube (profile=$MINIKUBE_PROFILE)。"
  minikube start -p "$MINIKUBE_PROFILE" --memory=4096 --cpus=2
else
  echo "[資訊] Minikube 已執行 (profile=$MINIKUBE_PROFILE)。"
fi

echo "[資訊] 確認 ingress 外掛啟用。"
minikube addons enable ingress -p "$MINIKUBE_PROFILE"

