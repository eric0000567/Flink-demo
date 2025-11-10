#!/usr/bin/env python3
# Copyright
# SPDX-License-Identifier: Apache-2.0

import json
import os

from pyflink.common import Types
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import RuntimeExecutionMode, StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    DeliveryGuarantee,
    KafkaRecordSerializationSchema,
    KafkaSink,
)


def main() -> None:
    input_path = os.environ.get("FLINK_INPUT_PATH", "/opt/flink/input/word_source.txt")
    bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS")
    if not bootstrap_servers:
        raise RuntimeError("環境變數 KAFKA_BOOTSTRAP_SERVERS 未設定，無法建立 Kafka Sink。")
    output_topic = os.environ.get("KAFKA_OUTPUT_TOPIC", "flink-wordcount")
    parallelism = int(os.environ.get("FLINK_PARALLELISM", "1"))

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    env.set_parallelism(parallelism)

    lines = env.read_text_file(input_path).name("word-source")

    words = lines.flat_map(
        lambda line: [token.lower() for token in line.strip().split() if token],
        output_type=Types.STRING(),
    )

    keyed_counts = (
        words.map(lambda w: (w, 1), output_type=Types.TUPLE([Types.STRING(), Types.INT()]))
        .key_by(lambda x: x[0])
        .reduce(lambda a, b: (a[0], a[1] + b[1]))
    )

    serialized = keyed_counts.map(
        lambda pair: json.dumps({"word": pair[0], "count": pair[1]}),
        output_type=Types.STRING(),
    )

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

    serialized.sink_to(kafka_sink)

    env.execute("local-file-wordcount-to-kafka")


if __name__ == "__main__":
    main()

