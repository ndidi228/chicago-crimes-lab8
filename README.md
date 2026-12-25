# ЛР 8. Chicago Crimes

## Запуск стенда

Создайте папку datasets и сохраните в неё датасет под именем chicago_crimes_full.csv (https://huggingface.co/datasets/gymprathap/Chicago-Crime-Dataset/resolve/main/Crimes_-_2001_to_Present_20240713.csv) как `datasets/chicago_crimes_full.csv`. Если айпи отличается то нужно поменять в clickhouse/docker-compose-clickhouse.yaml.

В папках сервисов, где есть `fs/volumes`, выполните

chmod -R 775 ./fs/volumes


Запустите стенд из корня проекта.


docker compose -f docker-compose-clickhouse-airflow-kafka-final.yaml up


После запуска Kafka создайте топик.


docker exec -it kafka-kraft-single /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create \
  --topic chicago_crimes_stream \
  --partitions 3 \
  --replication-factor 1


## Загрузка данных

Выполните sql/init_schema.sql в ClickHouse. В Airflow откройте  Admin -> Connections и проверьте подключения click_test (ClickHouse) и kafka_default (Apache Kafka).

Для kafka_default в поле Config Dict укажите


{
  "bootstrap.servers": "kafka:9092",
  "group.id": "airflow_kafka_watcher_group",
  "security.protocol": "PLAINTEXT",
  "auto.offset.reset": "earliest",
  "enable.auto.commit": false
}


Включите `chicago_crimes_incremental_etl_dag` и `chicago_crimes_kafka_watcher_dag`. Из корня проекта запустите генератор.


chmod +x ./stream_generator.py
./stream_generator.py


При повторном запуске укажите в --start-row номер из строки «Следующая строка CSV».
