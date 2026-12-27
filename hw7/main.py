import csv
import html
import json
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
from confluent_kafka import Consumer, KafkaException, Producer
from pyiceberg.catalog import load_catalog

ROOT = Path("/tmp/vac-hw6-lake")
BROKER = "127.0.0.1:39192"
LIMIT = 150
TABLE = "stream.answers"
FIELDS = ["vacancy_id", "grade", "work_format", "model", "answered_at"]
SCHEMA = pa.schema([("vacancy_id", pa.int64()), *((field, pa.string()) for field in FIELDS[1:])])

GRADES = {
    "lead": r"\b(?:lead|team\s*lead|tech\s*lead|тимлид\w*|техлид\w*|ведущ\w*)\b",
    "senior": r"\b(?:senior|сеньор\w*|старш\w*)\b",
    "middle": r"\b(?:middle|mid(?:-level)?|мидл\w*)\b",
    "junior": r"\b(?:junior|jun|джун\w*|младш\w*|стаж[её]р\w*|intern\w*)\b",
}
FORMATS = {
    "гибрид": r"\b(?:гибрид\w*|hybrid|комбинированн\w+\s+формат)\b",
    "удалённо": r"\b(?:удал[её]н(?:н\w*|к\w*)|дистанционн\w*|remote)\b",
    "офис": r"\b(?:офис\w*|on[- ]?site)\b",
}


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def catalog():
    return load_catalog("lake", type="sql", uri=f"sqlite:///{ROOT}/catalog.sqlite",
                        warehouse=(ROOT / "warehouse").as_uri())


def selected(source):
    table = catalog().load_table("silver.vacancies")
    rows = table.scan(selected_fields=("source", "vacancy_id", "name", "published")).to_arrow().to_pylist()
    rows.sort(key=lambda row: (row["published"], row["vacancy_id"]), reverse=True)
    ids = {(row["source"], str(row["vacancy_id"])) for row in rows}
    csv.field_size_limit(16 * 1024 * 1024)
    with source.open(encoding="utf-8-sig", newline="") as file:
        descriptions = {
            (row["source"], row["vacancy_id"]): row["description"]
            for row in csv.DictReader(file)
            if (row["source"], row["vacancy_id"]) in ids
        }

    seen = set()
    result = []
    skipped = 0
    for row in rows:
        description = descriptions[row["source"], str(row["vacancy_id"])]
        if description in seen:
            skipped += 1
            continue
        seen.add(description)
        result.append({**row, "description": description})
        if len(result) == LIMIT:
            break
    if len(result) != LIMIT:
        raise ValueError(f"Недостаточно уникальных описаний: {len(result)}")
    print(f"Silver: {len(rows)} вакансий; отобрано {len(result)}; пропущено повторов описаний: {skipped}")
    for label, item in (("Первая", result[0]), ("Последняя", result[-1])):
        print(f"{label}: {item['published']} vacancy_id={item['vacancy_id']}")
    return result


def send(producer, topic, data):
    def delivered(error, _):
        if error is not None:
            raise KafkaException(error)

    producer.produce(topic, key=str(data["vacancy_id"]), value=json.dumps(data, ensure_ascii=False),
                     on_delivery=delivered)
    if producer.flush(15):
        raise TimeoutError(f"Нет подтверждения записи в {topic}")


def produce(source):
    producer = Producer({"bootstrap.servers": BROKER, "enable.idempotence": True})
    for row in selected(source):
        data = {field: row[field] for field in ("vacancy_id", "name", "description")}
        send(producer, "vacancies", {**data, "sent_at": now()})
    print(f"{now()} Kafka подтвердила {LIMIT} сообщений в vacancies")


def subscribe(group, topic):
    consumer = Consumer({
        "bootstrap.servers": BROKER, "group.id": group, "auto.offset.reset": "earliest",
        "enable.auto.commit": False, "session.timeout.ms": 10000,
    })
    consumer.subscribe([topic])
    return consumer


def messages(consumer):
    while True:
        message = consumer.poll(1)
        if message is not None:
            if message.error():
                raise KafkaException(message.error())
            yield message, json.loads(message.value())


def commit(consumer, message):
    for partition in consumer.commit(message=message, asynchronous=False):
        if partition.error:
            raise KafkaException(partition.error)


def decide():
    consumer = subscribe("hw7-decision", "vacancies")
    producer = Producer({"bootstrap.servers": BROKER, "enable.idempotence": True})
    try:
        for message, row in messages(consumer):
            title = row["name"].lower()
            text = html.unescape(re.sub(r"<[^>]*>", " ", row["description"])).lower()
            grade = next((name for name, pattern in GRADES.items() if re.search(pattern, title)), None)
            if grade is None:
                grade = next((name for name, pattern in GRADES.items() if re.search(pattern, text)),
                             "unknown")
            work = next((name for name, pattern in FORMATS.items()
                         if re.search(pattern, f"{title} {text}")), "не указано")
            time.sleep(1)
            send(producer, "answers", {
                "vacancy_id": row["vacancy_id"], "grade": grade, "work_format": work,
                "model": "regex-php", "answered_at": now(),
            })
            commit(consumer, message)
            print(f"{now()} offset={message.offset()} next={message.offset() + 1} "
                  f"id={row['vacancy_id']} grade={grade} format={work}")
    finally:
        consumer.close()


def sink():
    db = catalog()
    db.create_namespace_if_not_exists("stream")
    table = db.create_table_if_not_exists(TABLE, SCHEMA)
    seen = {row["vacancy_id"] for row in table.scan(selected_fields=("vacancy_id",)).to_arrow().to_pylist()}
    if len(seen) == LIMIT:
        return
    consumer = subscribe("hw7-sink", "answers")
    try:
        for message, row in messages(consumer):
            applied = row["vacancy_id"] not in seen
            if applied:
                table.append(pa.Table.from_pylist([row], schema=SCHEMA))
                seen.add(row["vacancy_id"])
            commit(consumer, message)
            print(f"{now()} rows={len(seen)} id={row['vacancy_id']} "
                  f"{'записана' if applied else 'повтор пропущен'}")
            if len(seen) == LIMIT:
                break
    finally:
        consumer.close()


def export(source, output):
    expected = {row["vacancy_id"] for row in selected(source)}
    rows = catalog().load_table(TABLE).scan().to_arrow().to_pylist()
    actual = {row["vacancy_id"] for row in rows}
    missing, extra = expected - actual, actual - expected
    duplicates = len(rows) - len(actual)
    print(f"Iceberg: строк={len(rows)}, уникальных ID={len(actual)}, "
          f"пропусков={len(missing)}, лишних={len(extra)}, дублей={duplicates}")
    if missing or extra or duplicates:
        raise ValueError("Нарушена целостность ответов")
    with output.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(sorted(rows, key=lambda row: row["vacancy_id"]))
    print(f"Выгружено {len(rows)} ответов: {output.name}")


if __name__ == "__main__":
    match sys.argv[1:]:
        case ["produce", source]:
            produce(Path(source))
        case ["decide"]:
            decide()
        case ["sink"]:
            sink()
        case ["export", source, output]:
            export(Path(source), Path(output))
        case _:
            raise SystemExit("produce CSV | decide | sink | export CSV OUTPUT")
