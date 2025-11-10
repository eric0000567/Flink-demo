#!/usr/bin/env python3
import subprocess
import sys
import time
import uuid
from typing import Optional

NAMESPACE = "kafka"
PRODUCER_POD = "kafka-producer"
CONSUMER_POD = "kafka-consumer"
TOPIC = "chat-messages"


def run_cmd(
    cmd: list[str],
    *,
    capture_output: bool = True,
    text: bool = True,
    input_data: Optional[str] = None,
) -> subprocess.CompletedProcess:
    return subprocess.run(
        cmd,
        check=True,
        capture_output=capture_output,
        text=text,
        input=input_data,
    )


def ensure_pod_ready(pod_name: str) -> None:
    run_cmd(
        [
            "kubectl",
            "wait",
            f"pod/{pod_name}",
            "-n",
            NAMESPACE,
            "--for=condition=Ready",
            "--timeout=60s",
        ],
        capture_output=False,
    )


def main() -> int:
    # 確認 Producer / Consumer 皆就緒
    ensure_pod_ready(PRODUCER_POD)
    ensure_pod_ready(CONSUMER_POD)

    message_id = str(uuid.uuid4())
    message = f"SMOKE|{message_id}|kafka smoke test"

    print(f"[測試] 傳送訊息至主題 `{TOPIC}`: {message}")
    run_cmd(
        [
            "kubectl",
            "exec",
            "-n",
            NAMESPACE,
            PRODUCER_POD,
            "-c",
            "producer",
            "--stdin",
            "--",
            "bash",
            "-c",
            f"/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server demo-kafka-kafka-bootstrap:9092 --topic {TOPIC}",
        ],
        capture_output=True,
        input_data=message + "\n",
    )

    time.sleep(2)

    print("[測試] 啟動臨時 Consumer 取得訊息。")
    consumer_group = f"smoke-{message_id}"
    consume_proc = run_cmd(
        [
            "kubectl",
            "exec",
            "-n",
            NAMESPACE,
            CONSUMER_POD,
            "-c",
            "consumer",
            "--",
            "bash",
            "-c",
            (
                "/opt/kafka/bin/kafka-console-consumer.sh "
                "--bootstrap-server demo-kafka-kafka-bootstrap:9092 "
                f"--topic {TOPIC} "
                f"--group {consumer_group} "
                "--max-messages 100 "
                "--timeout-ms 10000 "
                "--consumer-property auto.offset.reset=earliest"
            ),
        ],
        capture_output=True,
    )
    logs = consume_proc.stdout.strip()
    if consume_proc.stderr:
        print("[資訊] Consumer STDERR：")
        print(consume_proc.stderr.strip())

    print("[測試] Consumer 輸出：")
    print(logs)

    if message in logs:
        print(f"[成功] 成功收到訊息 ID: {message_id}")
        return 0

    print("[失敗] 未在 Consumer 日誌中找到剛剛傳送的訊息。", file=sys.stderr)
    return 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except subprocess.CalledProcessError as exc:
        print(f"[錯誤] 指令執行失敗: {' '.join(exc.cmd)}\n{exc.stderr}", file=sys.stderr)
        sys.exit(exc.returncode)

