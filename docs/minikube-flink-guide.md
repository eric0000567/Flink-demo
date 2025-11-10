## Minikube Flink 使用指南

本文件示範如何在現有 Minikube 叢集上部署最小化 Flink Session Cluster，將本地文字檔的字串計數結果送入 Kafka。

### 預備條件
- 已完成 `docs/minikube-kafka-guide.md` 的步驟，Kafka 叢集運行於 `kafka` 命名空間
- 已安裝 `kubectl`
- 專案根目錄：`/Users/eric/gitSource/flink-demo`

### 1. 準備文字檔
預設會使用 `data/word_source.txt`。可自行編輯或提供其他檔案：

```bash
cat <<'EOF' > data/word_source.txt
hello flink demo hello kafka
flink streaming demo data
kafka integration with flink streaming
EOF
```

若要使用其他檔案，後續執行部署腳本時加入環境變數 `FLINK_INPUT_FILE=/absolute/path/to/file`。

### 2. 部部署 Flink Session Cluster 與作業
```bash
./scripts/deploy-flink.sh
```

腳本流程摘要：
- 建立（或更新）`flink` 命名空間
- 建立兩個 ConfigMap：
  - `flink-word-source`：文字檔內容
  - `flink-wordcount-job`：PyFlink 作業 `flink/wordcount_to_kafka.py`
- 套用 `k8s/flink-session-cluster.yaml` 啟動 JobManager / TaskManager
  - 於 `initContainer` 自動下載 Kafka Connector (`flink-connector-kafka-3.2.0-1.19.jar`) 至 `/opt/flink/usrlib`
  - 將文字檔掛載至 Pod 的 `/opt/flink/input`
- 套用 `k8s/flink-submit-job.yaml` 發送一次性 Job，提交 PyFlink WordCount 作業
- 等待提交 Job 完成（成功即代表 Flink Job 已被 Session Cluster 接手執行）

常用參數：

```bash
FLINK_INPUT_FILE=/path/to/source.txt \
KAFKA_BOOTSTRAP_SERVERS=demo-kafka-kafka-bootstrap.kafka:9092 \
KAFKA_OUTPUT_TOPIC=flink-wordcount \
FLINK_PARALLELISM=2 \
./scripts/deploy-flink.sh
```

> 腳本會將上述環境變數套入 `k8s/flink-submit-job.yaml` 模板產生臨時檔案再部署，若需固定值可直接修改 YAML。

### 3. 驗證 Flink 作業
1. 確認 Flink Pods 狀態：
   ```bash
   kubectl get pods -n flink
   ```
   `flink-jobmanager-...`、`flink-taskmanager-...` 應為 `Running`，`flink-wordcount-submit-...` 會在提交完成後變成 `Completed`。

2. 檢查 Flink Web UI：
   ```bash
   kubectl port-forward svc/flink-jobmanager -n flink 8081:8081
   ```
   開啟 `http://localhost:8081` 檢視作業狀態與指標。

3. 驗證 Kafka 內容（沿用 Kafka Guide 的 Pod）：
   ```bash
   kubectl -n kafka exec -it kafka-consumer -- \
     /opt/kafka/bin/kafka-console-consumer.sh \
     --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
     --topic flink-wordcount \
     --from-beginning \
     --max-messages 10
   ```
   輸出為 JSON，例如：
   ```json
   {"word":"flink","count":3}
   {"word":"demo","count":2}
   ```

### 4. 重新提交或更新作業
- 更新文字檔：重新執行 `kubectl create configmap ... --dry-run | kubectl apply` 或使用 `./scripts/deploy-flink.sh`。
- 更新 PyFlink 作業：編輯 `flink/wordcount_to_kafka.py` 後再執行腳本，會自動覆蓋 ConfigMap 並重新提交。
- 若只想重新跑提交流程，可刪除舊的 Job：
  ```bash
  kubectl delete job/flink-wordcount-submit -n flink
  ./scripts/deploy-flink.sh
  ```

### 5. 清理資源
```bash
kubectl delete job/flink-wordcount-submit -n flink --ignore-not-found
kubectl delete deployment/flink-jobmanager -n flink --ignore-not-found
kubectl delete deployment/flink-taskmanager -n flink --ignore-not-found
kubectl delete service/flink-jobmanager -n flink --ignore-not-found
kubectl delete configmap/flink-word-source -n flink --ignore-not-found
kubectl delete configmap/flink-wordcount-job -n flink --ignore-not-found
# 視需求保留或刪除整個 namespace
# kubectl delete namespace flink
```

### 常見問題
- **Job 提交失敗 (ClassNotFound)**：確認 JobManager / TaskManager `initContainer` 成功下載 Kafka Connector，可用 `kubectl logs deployment/flink-jobmanager -n flink -c download-kafka-connector` 檢查。
- **Kafka 無資料**：確認 Kafka Topic 存在且 `KAFKA_BOOTSTRAP_SERVERS` 指向 Kafka service `demo-kafka-kafka-bootstrap.kafka:9092`，必要時重新指定環境變數並部署。
- **文字檔更新未生效**：ConfigMap 更新後須重新提交 Job，執行 `./scripts/deploy-flink.sh` 或手動刪除並重建 Job。

