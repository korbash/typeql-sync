#!/bin/sh
# Проверки Kafka-коннектора.
#
#   scripts/test-kafka.sh
#       Брокер librdkafka MockCluster внутри процесса теста. Внешних систем нет.
#
#   TYPEQL_SYNC_KAFKA_BROKER=localhost:9092 scripts/test-kafka.sh
#       Дополнительно прогоняет проверку на настоящем локальном брокере.
#       Тема создаётся со случайным именем (нужно auto.create.topics.enable)
#       либо задаётся через TYPEQL_SYNC_KAFKA_TOPIC.
#
# Рабочие кластеры не трогать: переменная должна указывать на локальный тестовый брокер.
set -eu

cd "$(dirname "$0")/.."

echo "== Kafka: изолированный брокер MockCluster =="
cargo test --features kafka --test kafka

if [ -n "${TYPEQL_SYNC_KAFKA_BROKER:-}" ]; then
    echo "== Kafka: настоящий брокер ${TYPEQL_SYNC_KAFKA_BROKER} =="
    cargo test --features kafka --test kafka -- --ignored --nocapture real_broker_roundtrip
else
    echo "== Настоящий брокер пропущен: TYPEQL_SYNC_KAFKA_BROKER не задан =="
fi
