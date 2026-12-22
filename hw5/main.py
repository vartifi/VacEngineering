import csv
import io
import json
import os
import re
import resource
import sys
from collections import Counter
from itertools import combinations
from pathlib import Path

import boto3

BUCKET = "hh-lake"
SOURCE = "vacancies.ndjson"
PHP = re.compile(r"(^|[^a-z0-9])php([^a-z0-9]|$)")


def count(client, index, parts):
    size = client.head_object(Bucket=BUCKET, Key=SOURCE)["ContentLength"]
    start, end = size * index // parts, size * (index + 1) // parts
    offset = max(0, start - 1)
    pairs = Counter()
    selected = 0

    body = client.get_object(Bucket=BUCKET, Key=SOURCE, Range=f"bytes={offset}-")["Body"]
    with body:
        lines = body.iter_lines(chunk_size=256 * 1024, keepends=True)
        if start:
            offset += len(next(lines))
        for line in lines:
            if offset >= end:
                break
            offset += len(line)
            vacancy = json.loads(line)
            if PHP.search(vacancy["name"].lower()):
                selected += 1
                skills = sorted({
                    skill.strip(" ").lower()
                    for skill in vacancy.get("key_skills") or []
                    if skill and skill.strip(" ")
                })
                pairs.update(combinations(skills, 2))

    print(f"Часть {index + 1}/{parts}: байты [{start}, {end}), PHP-вакансий {selected}")
    return selected, pairs


def write_part(client, index, selected, pairs):
    rows = [[*pair, frequency] for pair, frequency in pairs.items()]
    client.put_object(Bucket=BUCKET, Key=f"hw5/part-{index}.json",
                      Body=json.dumps([selected, rows], ensure_ascii=False).encode())


def reduce_parts(client, parts):
    selected, pairs = 0, Counter()
    for index in range(parts):
        body = client.get_object(Bucket=BUCKET, Key=f"hw5/part-{index}.json")["Body"]
        with body:
            partial, rows = json.load(body)
        selected += partial
        pairs.update({(a, b): frequency for a, b, frequency in rows})
    return selected, pairs


def publish(client, mode, selected, pairs):
    rows = sorted(pairs.items(), key=lambda row: (-row[1], row[0]))
    body = client.get_object(Bucket=BUCKET, Key="hw3/skills-2.csv")["Body"]
    with body:
        baseline = csv.DictReader(io.StringIO(body.read().decode()))
        expected = [((row["skill_1"], row["skill_2"]), int(row["vacancies"])) for row in baseline]
    if selected != 191 or rows != expected:
        raise ValueError("Частоты отличаются от результатов HW3")

    output = io.StringIO(newline="")
    writer = csv.writer(output)
    writer.writerow(["skill_1", "skill_2", "vacancies"])
    writer.writerows([*pair, n] for pair, n in rows)
    key = f"hw5/{mode}.csv"
    client.put_object(Bucket=BUCKET, Key=key, Body=output.getvalue().encode())
    print(f"s3://{BUCKET}/{key}: {selected} вакансий, {len(pairs)} пар, {sum(pairs.values())} вхождений")
    print("Топ-10 совпал с HW3; сверены все пары")
    for (a, b), n in rows[:10]:
        print(f"{a} + {b}: {n}")


def main():
    mode = sys.argv[1]
    client = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"])
    if mode == "single":
        publish(client, mode, *count(client, 0, 1))
    elif mode == "map":
        index = int(os.environ["JOB_COMPLETION_INDEX"])
        write_part(client, index, *count(client, index, int(sys.argv[2])))
    elif mode == "reduce":
        publish(client, mode, *reduce_parts(client, int(sys.argv[2])))
    else:
        raise SystemExit(f"Неизвестный режим: {mode}")

    peak = int(Path("/sys/fs/cgroup/memory.peak").read_text()) / 1024**2
    print(f"Пик памяти cgroup: {peak:.1f} МиБ; RSS Python: "
          f"{resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024:.1f} МиБ")


if __name__ == "__main__":
    main()
