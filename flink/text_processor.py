#!/usr/bin/env python3
# Copyright
# SPDX-License-Identifier: Apache-2.0

import os
import re

from pyflink.common import Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import RuntimeExecutionMode, StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    DeliveryGuarantee,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)


# 髒話過濾字典
PROFANITY_MAP = {
    "fuck": "love",
    "damn": "darn",
    "shit": "shoot",
    "ass": "butt",
    "bitch": "friend",
    "hell": "heck",
    # 可以繼續添加更多
}


def mask_numbers(text: str) -> str:
    """將文字中的數字替換為 *"""
    return re.sub(r'\d', '*', text)


def to_lowercase(text: str) -> str:
    """將文字轉換為全部小寫"""
    return text.lower()


def filter_profanity(text: str) -> str:
    """將髒話替換為友善的詞彙"""
    result = text
    # 不區分大小寫的替換
    for profanity, replacement in PROFANITY_MAP.items():
        # 使用正則表達式進行單詞邊界匹配，不區分大小寫
        pattern = re.compile(r'\b' + re.escape(profanity) + r'\b', re.IGNORECASE)
        result = pattern.sub(replacement, result)
    return result


def process_text(text: str) -> str:
    """整合所有處理步驟：數字遮罩、轉小寫、髒話過濾"""
    # 步驟 1: 數字遮罩
    text = mask_numbers(text)
    # 步驟 2: 轉小寫
    text = to_lowercase(text)
    # 步驟 3: 髒話過濾
    text = filter_profanity(text)
    return text


def main() -> None:
    bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS")
    if not bootstrap_servers:
        raise RuntimeError("環境變數 KAFKA_BOOTSTRAP_SERVERS 未設定，無法建立 Kafka 連線。")

    input_topic = os.environ.get("KAFKA_INPUT_TOPIC", "flink-input")
    output_topic = os.environ.get("KAFKA_OUTPUT_TOPIC", "flink-processed-output")
    consumer_group = os.environ.get("KAFKA_GROUP_ID", "flink-text-processor-group")
    parallelism = int(os.environ.get("FLINK_PARALLELISM", "1"))

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    env.set_parallelism(parallelism)

    # 從 Kafka 讀取資料
    kafka_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(bootstrap_servers)
        .set_topics(input_topic)
        .set_group_id(consumer_group)
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    source_stream = env.from_source(
        kafka_source,
        WatermarkStrategy.no_watermarks(),
        "kafka-source",
    )

    # 進行文字處理：數字遮罩、轉小寫、髒話過濾
    processed_stream = source_stream.map(
        lambda text: process_text(text),
        output_type=Types.STRING(),
    ).name("text-processor")

    # 寫回 Kafka
    kafka_sink = (
        KafkaSink.builder()
        .set_bootstrap_servers(bootstrap_servers)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(output_topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )

    processed_stream.sink_to(kafka_sink).name("kafka-sink")

    # 對於流式作業，使用 execute 提交
    # 注意：在 Kubernetes Job 中，flink run 命令會自動處理流式作業的提交
    # 作業會在集群中持續運行，即使 Python 程式結束
    env.execute("kafka-text-processor")


if __name__ == "__main__":
    main()

