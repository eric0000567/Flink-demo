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


def mask_numbers(text: str) -> str:
    """將文字中的數字替換為 *"""
    return re.sub(r'\d', '*', text)


def main() -> None:
    bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS")
    if not bootstrap_servers:
        raise RuntimeError("環境變數 KAFKA_BOOTSTRAP_SERVERS 未設定，無法建立 Kafka 連線。")

    input_topic = os.environ.get("KAFKA_INPUT_TOPIC", "flink-input")
    output_topic = os.environ.get("KAFKA_OUTPUT_TOPIC", "flink-masked-output")
    consumer_group = os.environ.get("KAFKA_GROUP_ID", "flink-mask-group")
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

    # 進行數字遮罩處理
    masked_stream = source_stream.map(
        lambda text: mask_numbers(text),
        output_type=Types.STRING(),
    ).name("mask-numbers")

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

    masked_stream.sink_to(kafka_sink).name("kafka-sink")

    # 對於流式作業，使用 execute 提交
    # 注意：在 Kubernetes Job 中，flink run 命令會自動處理流式作業的提交
    # 作業會在集群中持續運行，即使 Python 程式結束
    env.execute("kafka-number-masking")


if __name__ == "__main__":
    main()

