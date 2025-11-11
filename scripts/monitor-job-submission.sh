#!/usr/bin/env bash
# 監控 Flink 作業提交進度
set -euo pipefail

FLINK_NAMESPACE="${FLINK_NAMESPACE:-flink}"
KUBECTL_BIN="${KUBECTL_BIN:-kubectl}"

function log_info() {
    echo -e "\033[0;34m[資訊]\033[0m $1"
}

function log_success() {
    echo -e "\033[0;32m[成功]\033[0m $1"
}

function log_error() {
    echo -e "\033[0;31m[錯誤]\033[0m $1" >&2
}

function get_submit_pod() {
    local pod=$("$KUBECTL_BIN" get pods -n "$FLINK_NAMESPACE" \
        -l batch.kubernetes.io/job-name=flink-text-processor-submit \
        --field-selector=status.phase=Running \
        -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")
    echo "$pod"
}

function get_jobmanager_pod() {
    local pod=$("$KUBECTL_BIN" get pods -n "$FLINK_NAMESPACE" \
        -l app=flink,component=jobmanager \
        --field-selector=status.phase=Running \
        -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")
    echo "$pod"
}

function check_flink_jobs() {
    local jobmanager_pod="$1"
    if [[ -z "$jobmanager_pod" ]]; then
        echo ""
        return
    fi
    
    local jobs=$("$KUBECTL_BIN" exec "$jobmanager_pod" -n "$FLINK_NAMESPACE" -- \
        curl -s http://localhost:8081/jobs 2>/dev/null | \
        python3 -c "import sys, json; data=json.load(sys.stdin); \
         jobs=[j for j in data.get('jobs', []) if 'text-processor' in j.get('name', '').lower() and j.get('status') == 'RUNNING']; \
         print('|'.join([j['id'] + ':' + j.get('name', 'N/A') for j in jobs]))" 2>/dev/null || echo "")
    echo "$jobs"
}

function main() {
    log_info "監控 Flink 文字處理作業提交進度..."
    
    local submit_pod=$(get_submit_pod)
    if [[ -z "$submit_pod" ]]; then
        log_error "找不到提交 Pod。請確認作業已提交。"
        exit 1
    fi
    
    log_info "提交 Pod: $submit_pod"
    
    local jobmanager_pod=$(get_jobmanager_pod)
    if [[ -z "$jobmanager_pod" ]]; then
        log_error "找不到 JobManager Pod。"
        exit 1
    fi
    
    log_info "JobManager Pod: $jobmanager_pod"
    
    local max_wait=600  # 最多等待 10 分鐘
    local elapsed=0
    local check_interval=10
    
    while [[ $elapsed -lt $max_wait ]]; do
        # 檢查 Pod 狀態
        local pod_status=$("$KUBECTL_BIN" get pod "$submit_pod" -n "$FLINK_NAMESPACE" \
            -o jsonpath='{.status.phase}' 2>/dev/null || echo "Unknown")
        
        # 檢查 Flink 作業
        local running_jobs=$(check_flink_jobs "$jobmanager_pod")
        
        if [[ -n "$running_jobs" ]]; then
            log_success "✅ Flink 作業已成功提交並運行！"
            echo ""
            IFS='|' read -ra JOBS <<< "$running_jobs"
            for job_info in "${JOBS[@]}"; do
                IFS=':' read -ra PARTS <<< "$job_info"
                local job_id="${PARTS[0]}"
                local job_name="${PARTS[1]}"
                log_success "  Job ID: $job_id"
                log_success "  Job Name: $job_name"
                echo ""
                log_info "查看作業詳情："
                echo "  kubectl exec -n $FLINK_NAMESPACE $jobmanager_pod -- curl -s http://localhost:8081/jobs/$job_id | python3 -m json.tool"
                echo ""
                log_info "Flink Web UI："
                echo "  http://localhost:8081/#/job/$job_id/overview"
            done
            exit 0
        fi
        
        if [[ "$pod_status" == "Succeeded" ]]; then
            log_info "提交 Pod 已完成，但未找到運行中的作業。"
            log_info "檢查提交日誌..."
            "$KUBECTL_BIN" logs -n "$FLINK_NAMESPACE" "$submit_pod" --container=submit --tail=50
            exit 1
        fi
        
        if [[ "$pod_status" == "Failed" ]]; then
            log_error "提交 Pod 失敗。"
            log_info "查看錯誤日誌："
            "$KUBECTL_BIN" logs -n "$FLINK_NAMESPACE" "$submit_pod" --container=submit --tail=50
            exit 1
        fi
        
        # 顯示進度
        local progress=$((elapsed * 100 / max_wait))
        echo -ne "\r[進度] 等待作業提交... (${progress}%) Pod 狀態: $pod_status"
        
        sleep "$check_interval"
        elapsed=$((elapsed + check_interval))
    done
    
    echo ""
    log_error "⏱️  等待超時（${max_wait}秒）。"
    log_info "提交 Pod 狀態：$pod_status"
    log_info "查看完整日誌："
    echo "  kubectl logs -n $FLINK_NAMESPACE $submit_pod --container=submit"
    exit 1
}

main

