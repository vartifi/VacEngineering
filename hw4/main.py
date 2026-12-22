import csv
import io
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from uuid import uuid4

from coordinator import BUCKET, HERE, INPUT, Job, coordinator, s3, zk

BASELINE = "hw3/skills-2.csv"


def wait_for(path, marker, process, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for line in path.read_text().splitlines():
            if line.startswith(marker):
                return line
        if process.poll() is not None:
            raise RuntimeError(f"Процесс завершился раньше сообщения {marker!r}: {path}")
        time.sleep(0.05)
    raise TimeoutError(f"Нет сообщения {marker!r}: {path}")


def load_baseline(storage):
    body = storage.get_object(Bucket=BUCKET, Key=BASELINE)["Body"]
    with body:
        reader = csv.DictReader(io.StringIO(body.read().decode()))
        return {(row["skill_1"], row["skill_2"]): int(row["vacancies"]) for row in reader}


def experiment(fencing):
    name = "fenced" if fencing else "unfenced"
    run_id = f"{name}-{uuid4().hex[:8]}"
    root = f"/vac-hw4/{run_id}"
    logs = HERE / "logs"
    logs.mkdir(exist_ok=True)
    resume = logs / f"{run_id}.resume"
    storage = s3()
    baseline = load_baseline(storage)
    assert (len(baseline), sum(baseline.values())) == (1711, 3643)
    metadata = storage.head_object(Bucket=BUCKET, Key=INPUT)
    client = zk()
    job = Job(client, root)
    processes = []

    def launch(role, filename):
        with filename.open("w") as log:
            process = subprocess.Popen(
                [sys.executable, "-u", str(Path(__file__)), "worker", root, role, str(int(fencing))],
                stdout=log, stderr=subprocess.STDOUT,
            )
        processes.append(process)
        return process

    try:
        job.initialize({"etag": metadata["ETag"], "size": metadata["ContentLength"]})
        print(f"FENCING={int(fencing)} root={root}", flush=True)
        primary_log = logs / f"{name}-primary.log"
        backup_log = logs / f"{name}-backup.log"
        primary = launch("primary", primary_log)
        print(wait_for(primary_log, "PAUSE_READY ", primary, 20), flush=True)
        backup = launch("backup", backup_log)
        stopped = time.monotonic_ns()
        primary.send_signal(signal.SIGSTOP)
        print(f"SIGSTOP primary monotonic_ns={stopped}", flush=True)
        election = wait_for(backup_log, "LEADER ", backup, 25)
        elected = int(election.rsplit("=", 1)[1])
        print(election, flush=True)
        print(f"Время смены лидера: {(elected - stopped) / 1e9:.3f} с", flush=True)

        assert backup.wait(timeout=25) == 0
        assert "backup записал результат, версия=1" in backup_log.read_text()
        saved_data, saved_stat = client.get(job.result)
        assert saved_stat.version == 1
        print("Запасной координатор завершил расчёт. Версия указателя=1", flush=True)
        time.sleep(max(0, 40 - (time.monotonic_ns() - stopped) / 1e9))
        resume.touch()
        primary.send_signal(signal.SIGCONT)
        print(f"SIGCONT primary, пауза {(time.monotonic_ns() - stopped) / 1e9:.3f} с",
              flush=True)
        assert primary.wait(timeout=25) == 0
        final_data, stat = client.get(job.result)
        for data in (saved_data, final_data):
            record = json.loads(data)
            assert record["jobs"] == 191
            assert {(a, b): n for a, b, n in record["pairs"]} == baseline
        assert "RESULT вакансий=191 пар=1711 вхождений=3643" in primary_log.read_text()
        if fencing:
            assert "BadVersionError" in primary_log.read_text()
            assert final_data == saved_data and stat.version == 1
        else:
            assert "primary записал результат, версия=2" in primary_log.read_text()
            assert json.loads(final_data)["writer"] == "primary" and stat.version == 2

        record = json.loads(final_data)
        owners = (record["writer"], record["epoch"], stat.version)
        print("Указатель: writer=%s epoch=%s version=%s" % owners, flush=True)
        print("Полная сверка с HW3: 191 вакансия, 1711 пар, 3643 вхождения", flush=True)
    finally:
        resume.unlink(missing_ok=True)
        for process in processes:
            if process.poll() is None:
                process.kill()
                process.wait()
        client.stop()
        client.close()


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "worker":
        _, _, root, name, fencing = sys.argv
        coordinator(root, name, fencing == "1")
    else:
        experiment(os.environ.get("FENCING", "0") == "1")
