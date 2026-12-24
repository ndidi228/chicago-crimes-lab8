#!/usr/bin/env python3

import argparse
import csv
import json
import subprocess
# import time
from pathlib import Path


# Основные настройки генератора

BASE_DIR = Path(__file__).resolve().parent

CSV_PATH = BASE_DIR / "datasets" / "chicago_crimes_full.csv"

TOPIC = "chicago_crimes_stream"

BATCH_SIZE = 1000
# SEND_INTERVAL = 0.5

# Соответствие колонок CSV и таблицы Kafka Engine

FIELD_MAPPING = {
    "ID": "id",
    "Case Number": "case_number",
    "Date": "event_time",
    "Block": "block",
    "IUCR": "iucr",
    "Primary Type": "primary_type",
    "Description": "description",
    "Location Description": "location_description",
    "Arrest": "arrest",
    "Domestic": "domestic",
    "Beat": "beat",
    "District": "district",
    "Ward": "ward",
    "Community Area": "community_area",
    "FBI Code": "fbi_code",
    "X Coordinate": "x_coordinate",
    "Y Coordinate": "y_coordinate",
    "Year": "year",
    "Updated On": "updated_on",
    "Latitude": "latitude",
    "Longitude": "longitude",
    "Location": "location"
}

def send_batch(proc, batch):
    proc.stdin.write("".join(batch))
    proc.stdin.flush()
    batch.clear()
    
def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--start-row",
        type=int,
        default=1,
        help="Номер первой отправляемой строки CSV"
    )

    args = parser.parse_args()

    if args.start_row < 1:
        parser.error("--start-row должен быть не меньше 1")

    if not CSV_PATH.is_file():
        raise FileNotFoundError(CSV_PATH)

    # Команда запуска Kafka Producer.
    # Используем RoundRobinPartitioner из методички ЛР7.

    cmd = [
        "docker", "exec", "-i", "kafka-kraft-single",
        "/opt/kafka/bin/kafka-console-producer.sh",
        "--bootstrap-server", "kafka:9092",
        "--topic", TOPIC,
        "--producer-property",
        "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner",
        "--producer-property", "acks=all"
    ]

    proc = subprocess.Popen(
        cmd,
        stdin=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        start_new_session=True

    )
    
    batch = []
    
    total_count = 0
    valid_count = 0
    business_error_count = 0
    json_error_count = 0

    last_row = args.start_row - 1

    print("Генератор запущен", flush=True)
    print(f"Файл: {CSV_PATH}", flush=True)
    print(f"Топик: {TOPIC}", flush=True)
    print(f"Начальная строка: {args.start_row}", flush=True)
    print(f"Размер батча: {BATCH_SIZE}", flush=True)
    # print(f"Пауза между батчами: {SEND_INTERVAL} сек.", flush=True)
    print("Для остановки нажмите Ctrl+C\n", flush=True)

    try:

        with open(
            CSV_PATH,
            encoding="utf-8-sig",
            newline=""
        ) as file:

            reader = csv.DictReader(file)

            for i, row in enumerate(reader, start=1):

                if i < args.start_row:
                    continue

                # Формирование JSON по структуре Kafka Engine.

                message = {
                    target: row[source]
                    for source, target in FIELD_MAPPING.items()
                }

                # Каждое 25-е сообщение — битый JSON.

                if i % 25 == 0:

                    payload = '{"broken_json_payload": 12345'

                    message_type = "JSON_ERROR"

                # Каждое 10-е сообщение — бизнес-ошибка.

                elif i % 10 == 0:

                    message["id"] = "-100"

                    payload = json.dumps(
                        message,
                        ensure_ascii=False
                    )

                    message_type = "BUSINESS_ERROR"

                # Остальные сообщения отправляются без изменений.

                else:

                    payload = json.dumps(
                        message,
                        ensure_ascii=False
                    )

                    message_type = "NORMAL"

                # Добавляем сообщение в батч
                batch.append(payload + "\n")

                total_count += 1

                if message_type == "JSON_ERROR":
                    json_error_count += 1

                elif message_type == "BUSINESS_ERROR":
                    business_error_count += 1

                else:
                    valid_count += 1

                # Отправляем накопленный батч
                if len(batch) >= BATCH_SIZE:
                    send_batch(proc, batch)
                    last_row = i

                    print(f"Передано до строки {last_row}", flush=True)

                    # time.sleep(SEND_INTERVAL)

            # Отправляем остаток после окончания CSV
            if batch:
                send_batch(proc, batch)
                last_row = i

    except KeyboardInterrupt:

        print("\nОстановка генератора...", flush=True)

    finally:

        try:
            proc.stdin.close()
        except BrokenPipeError:
            pass

        return_code = proc.wait()

        print("\nИТОГИ РАБОТЫ")
        print(f"Подготовлено: {total_count}")
        print(f"Передано в stdin: {last_row - args.start_row + 1}")
        print(f"Без внесённых ошибок: {valid_count}")
        print(f"Бизнес-ошибок: {business_error_count}")
        print(f"Битых JSON: {json_error_count}")
        print(f"Последняя строка CSV: {last_row}")
        print(f"Следующая строка CSV: {last_row + 1}")
        print(f"Код завершения Producer: {return_code}")

        if return_code != 0:
            print("ВНИМАНИЕ: проверьте доставку сообщений в Kafka.")


if __name__ == "__main__":
    main()
