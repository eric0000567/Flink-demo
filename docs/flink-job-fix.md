# Flink 文字處理作業問題診斷與修正

## 🔍 問題診斷

### 發現的問題

1. **網路超時錯誤**：下載 `apache-flink-libraries`（230MB）時發生 `ReadTimeoutError`
2. **pip 預設超時時間過短**：預設超時時間不足以下載大型套件

### 錯誤訊息

```
pip._vendor.urllib3.exceptions.ReadTimeoutError: HTTPSConnectionPool(host='files.pythonhosted.org', port=443): Read timed out.
```

## ✅ 修正方案

### 修改內容

在 `k8s/flink-text-processor-submit.yaml` 中，將 pip 安裝命令從：

```yaml
pip3 install --no-cache-dir apache-flink==1.19.1;
```

修改為：

```yaml
pip3 install --no-cache-dir --timeout=300 --retries=5 apache-flink==1.19.1;
```

### 參數說明

- `--timeout=300`：將超時時間從預設的 15 秒增加到 300 秒（5 分鐘）
- `--retries=5`：增加重試次數，提高下載成功率

## 🎯 驗證結果

### 作業提交成功

```
Job has been submitted with JobID added90c408cf27d4c61666d2028f577
```

### 檢查作業狀態

```bash
# 列出所有運行中的作業
./scripts/list-flink-jobs.sh

# 或直接查詢
kubectl exec -n flink flink-jobmanager-79d4c6c8cd-5dswd -- \
  curl -s http://localhost:8081/jobs | \
  python3 -c "import sys, json; data=json.load(sys.stdin); \
   jobs=[j for j in data.get('jobs', []) if j.get('status') == 'RUNNING']; \
   [print(f\"Job ID: {j['id']}, Name: {j.get('name', 'N/A')}\") for j in jobs]"
```

## 📝 後續步驟

### 1. 測試文字處理功能

```bash
# 終端 1：監控輸出
kubectl exec -it -n kafka kafka-consumer -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-processed-output \
  --from-beginning

# 終端 2：發送測試訊息
kubectl exec -it kafka-producer -n kafka -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server demo-kafka-kafka-bootstrap:9092 \
  --topic flink-input
```

### 2. 測試案例

| 輸入 | 預期輸出 |
|------|---------|
| `Hello123World FUCK` | `hello***world love` |
| `My phone is 0912345678 DAMN` | `my phone is ********** darn` |
| `Price: $99.99` | `price: $**.**` |

## 🔧 其他改進建議

### 1. 使用預構建的 Docker 映像

如果經常遇到網路問題，可以考慮：
- 創建包含 Python 和 PyFlink 的自定義 Docker 映像
- 使用 `apache/flink:1.19.1-scala_2.12-python3` 映像（如果可用）

### 2. 增加資源限制

如果 Pod 經常因為資源不足而失敗，可以增加：

```yaml
resources:
  requests:
    memory: "2Gi"
    cpu: "1"
  limits:
    memory: "4Gi"
    cpu: "2"
```

### 3. 使用本地快取

對於開發環境，可以考慮：
- 使用本地 PyPI 鏡像
- 預先下載並掛載 Python 套件

## 📚 相關文件

- `docs/resubmit-text-processor.md` - 重新提交作業指南
- `scripts/monitor-job-submission.sh` - 監控作業提交進度
- `scripts/list-flink-jobs.sh` - 列出運行中的作業
- `scripts/check-text-processor.sh` - 檢查文字處理作業狀態

