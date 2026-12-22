import json
import logging
import os
import re
import time
from collections import Counter
from itertools import combinations
from pathlib import Path

import boto3
from kazoo.client import KazooClient
from kazoo.exceptions import BadVersionError, NodeExistsError

HERE = Path(__file__).resolve().parent
HOSTS = os.environ.get("ZK_HOSTS", "127.0.0.1:22181,127.0.0.1:22182,127.0.0.1:22183")
BUCKET = "hh-lake"
INPUT = "vacancies.ndjson"
PHP = re.compile(r"(^|[^a-z0-9])php([^a-z0-9]|$)")
CHUNK = 256 * 1024
PAUSE_AT = 20


def pack(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


def s3():
    return boto3.client(
        "s3", endpoint_url=os.environ.get("S3_ENDPOINT", "http://127.0.0.1:19000"),
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    )


def zk():
    client = KazooClient(hosts=HOSTS, timeout=10)
    client.start(timeout=10)
    return client


def skill_pairs(lines):
    pairs = Counter()
    selected = 0
    for line in lines:
        vacancy = json.loads(line)
        if not PHP.search(vacancy["name"].lower()):
            continue
        selected += 1
        skills = sorted({
            skill.strip(" ").lower()
            for skill in vacancy.get("key_skills") or []
            if skill and skill.strip(" ")
        })
        pairs.update(combinations(skills, 2))
    return selected, pairs


def read_chunks(storage, etag, offset):
    response = storage.get_object(
        Bucket=BUCKET, Key=INPUT, Range=f"bytes={offset}-", IfMatch=etag,
    )
    body = response["Body"]
    tail = b""
    with body:
        for chunk in body.iter_chunks(chunk_size=CHUNK):
            lines = (tail + chunk).split(b"\n")
            tail = lines.pop()
            if lines:
                offset += sum(len(line) + 1 for line in lines)
                yield lines, offset
        if tail:
            yield [tail], offset + len(tail)


class Job:
    def __init__(self, client, root):
        self.client = client
        self.leader = root + "/leader"
        self.epoch = root + "/epoch"
        self.checkpoint = root + "/checkpoint"
        self.result = root + "/result"
        self.source = root + "/source"

    def initialize(self, source):
        self.client.create(self.source, pack(source), makepath=True)
        self.client.create(self.epoch, b"0")
        self.client.create(self.checkpoint, pack([0, 0, 0, []]))
        self.client.create(self.result, b"null")

    def elect(self, name):
        while True:
            if self.client.get(self.result)[0] != b"null":
                return None
            if self.client.exists(self.leader):
                time.sleep(0.1)
                continue
            _, stat = self.client.get(self.epoch)
            epoch = stat.version + 1
            txn = self.client.transaction()
            txn.create(self.leader, pack(name), ephemeral=True)
            txn.set_data(self.epoch, pack(epoch), version=stat.version)
            reply = txn.commit()
            if not any(isinstance(item, Exception) for item in reply):
                return epoch
            for error in reply:
                if isinstance(error, (NodeExistsError, BadVersionError)):
                    break
            else:
                raise RuntimeError(f"Ошибка выборов: {reply!r}")

    def write(self, path, value, epoch=None):
        if epoch is None:
            return self.client.set(path, pack(value)).version
        txn = self.client.transaction()
        txn.check(self.epoch, epoch)
        txn.set_data(path, pack(value))
        check, result = txn.commit()
        if isinstance(check, Exception):
            raise check
        if isinstance(result, Exception):
            raise result
        return result.version


def coordinator(root, name, fencing):
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    client = zk()
    try:
        job = Job(client, root)
        epoch = job.elect(name)
        if epoch is None:
            print("Работа уже завершена", flush=True)
            return
        print(f"LEADER {name} эпоха={epoch} monotonic_ns={time.monotonic_ns()}", flush=True)

        completed, offset, selected, saved = json.loads(client.get(job.checkpoint)[0])
        source = json.loads(client.get(job.source)[0])
        pairs = Counter({(a, b): n for a, b, n in saved})
        print(f"CHECKPOINT чанков={completed} offset={offset} вакансий={selected}", flush=True)

        if offset < source["size"]:
            for lines, offset in read_chunks(s3(), source["etag"], offset):
                added, counts = skill_pairs(lines)
                selected += added
                pairs.update(counts)
                completed += 1
                rows = [[*pair, n] for pair, n in sorted(pairs.items())]
                try:
                    job.write(job.checkpoint, [completed, offset, selected, rows], epoch)
                except BadVersionError:
                    print("CHECKPOINT отклонён: старая эпоха, считаю локально", flush=True)
                    for lines, offset in read_chunks(s3(), source["etag"], offset):
                        added, counts = skill_pairs(lines)
                        selected += added
                        pairs.update(counts)
                    break
                if name == "primary" and completed == PAUSE_AT:
                    print(f"PAUSE_READY чанков={completed} offset={offset}", flush=True)
                    while not (HERE / "logs" / f"{root.rsplit('/', 1)[-1]}.resume").exists():
                        time.sleep(0.05)
                    client.stop()
                    client.close()
                    client = zk()
                    job = Job(client, root)

        assert offset == source["size"], "Вход прочитан не полностью"
        rows = [[*pair, n] for pair, n in sorted(pairs.items())]
        print(f"RESULT вакансий={selected} пар={len(rows)} вхождений={sum(pairs.values())}",
              flush=True)
        record = {"writer": name, "epoch": epoch, "jobs": selected, "pairs": rows}
        try:
            version = job.write(job.result, record, epoch if fencing else None)
        except BadVersionError:
            print(f"{name} отклонён: BadVersionError, эпоха={epoch}", flush=True)
        else:
            print(f"{name} записал результат, версия={version}", flush=True)
    finally:
        client.stop()
        client.close()
