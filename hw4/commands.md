# HW4. Воспроизведение

Команды выполняются из корня репозитория в Bash на Linux. Требуются Docker Compose, `uv` и RustFS из HW3. В бакете `hh-lake` должны лежать исходный `vacancies.ndjson` и результат HW3 `hw3/skills-2.csv`. Оба берутся из того же хранилища.

## Ансамбль, кворум и эфемерный узел

```bash
docker start hw3-rustfs
docker compose -f hw4/compose.yaml up -d
mkdir -p hw4/logs

(
  set -eo pipefail
  zk() { docker compose -f hw4/compose.yaml "$@"; }

  status() {
    zk exec -T "$1" zkServer.sh status 2>&1
  }

  clean_cli() {
    sed -uE 's/^\[zk:[^]]+\] //'
  }

  ready() {
    for attempt in {1..25}; do
      if status "$1" | grep -q '^Mode:'; then
        return 0
      fi
      sleep 1
    done
    return 1
  }

  echo '$ docker compose ps'
  zk ps
  echo '=== Три сервера ==='
  for node in zk1 zk2 zk3; do
    ready "$node"
    echo "\$ zkServer.sh status ($node)"
    status "$node"
    echo "myid=$(zk exec -T "$node" cat /data/myid)"
  done

  probe="/hw4-quorum-$(date +%s%N)"
  echo '=== Остановка zk3, остаётся кворум ==='
  zk stop zk3
  for node in zk1 zk2; do
    ready "$node"
    echo "\$ zkServer.sh status ($node)"
    status "$node"
  done
  echo "\$ zkCli.sh: create $probe ok; get $probe"
  printf 'create %s ok\nget %s\nquit\n' "$probe" "$probe" |
    zk exec -T zk1 zkCli.sh -server 127.0.0.1:2181 2>&1 | clean_cli > /tmp/vac-hw4-quorum-client.log
  grep -E '^Created /hw4-quorum-|^ok$' /tmp/vac-hw4-quorum-client.log
  grep -qx 'ok' /tmp/vac-hw4-quorum-client.log

  echo '=== Остановка zk2, кворум потерян ==='
  zk stop zk2
  for attempt in {1..20}; do
    if ! status zk1 > /tmp/vac-hw4-noquorum.log; then
      break
    fi
    sleep 1
  done
  cat /tmp/vac-hw4-noquorum.log
  grep -q 'Error contacting service' /tmp/vac-hw4-noquorum.log
  echo "\$ zkCli.sh: get $probe"
  timeout 6s docker compose -f hw4/compose.yaml exec -T zk1 \
    zkCli.sh -server 127.0.0.1:2181 get "$probe" > /tmp/vac-hw4-noquorum-client.log 2>&1 || true
  if grep -qx 'ok' /tmp/vac-hw4-noquorum-client.log; then
    echo 'Неожиданно получен ответ без кворума' >&2
    exit 1
  fi
  grep -m 5 -E 'ConnectionLoss|KeeperError|not connected|EndOfStreamException' /tmp/vac-hw4-noquorum-client.log

  echo '=== Восстановление трёх серверов ==='
  zk start zk2 zk3
  for node in zk1 zk2 zk3; do
    ready "$node"
    echo "\$ zkServer.sh status ($node)"
    status "$node"
  done

  node="/hw4-ephemeral-$(date +%s%N)"
  closed=$(mktemp -d)/close
  echo "\$ zkCli.sh (клиент A): create -e $node probe"
  (
    printf 'create -e %s probe\n' "$node"
    for attempt in {1..100}; do
      if test -f "$closed"; then
        break
      fi
      sleep 0.1
    done
    printf 'quit\n'
  ) | zk exec -T zk1 zkCli.sh -server 127.0.0.1:2181 2>&1 | clean_cli > /tmp/vac-hw4-owner.log &
  owner=$!
  for attempt in {1..60}; do
    grep -q "^Created $node" /tmp/vac-hw4-owner.log && break
    sleep 0.1
  done
  grep "^Created $node" /tmp/vac-hw4-owner.log

  echo "\$ zkCli.sh (клиент B): stat $node"
  printf 'stat %s\nquit\n' "$node" |
    zk exec -T zk1 zkCli.sh -server 127.0.0.1:2181 2>&1 | clean_cli > /tmp/vac-hw4-observer.log
  grep -E '^ephemeralOwner = 0x[0-9a-f]*[1-9a-f][0-9a-f]*$' /tmp/vac-hw4-observer.log

  echo '$ zkCli.sh (клиент A): quit'
  touch "$closed"
  wait "$owner"
  unlink "$closed"
  rmdir "${closed%/*}"

  echo "\$ zkCli.sh (клиент B): stat $node"
  printf 'stat %s\nquit\n' "$node" |
    zk exec -T zk1 zkCli.sh -server 127.0.0.1:2181 2>&1 | clean_cli > /tmp/vac-hw4-observer.log || grep -q "Node does not exist: $node" /tmp/vac-hw4-observer.log
  grep "Node does not exist: $node" /tmp/vac-hw4-observer.log
) 2>&1 | tee hw4/logs/ensemble.log
```

## Отказ координатора

```bash
export AWS_ACCESS_KEY_ID=rustfsadmin AWS_SECRET_ACCESS_KEY=rustfsadmin
export AWS_DEFAULT_REGION=us-east-1 S3_ENDPOINT=http://127.0.0.1:19000
export UV_CACHE_DIR=/tmp/vac-hw3-uv
set -o pipefail
FENCING=0 uv run --no-project --with kazoo==2.11.0 --with boto3==1.45.6 \
  python hw4/main.py 2>&1 | tee hw4/logs/unfenced.log
FENCING=1 uv run --no-project --with kazoo==2.11.0 --with boto3==1.45.6 \
  python hw4/main.py 2>&1 | tee hw4/logs/fenced.log
```

Каждый эксперимент создаёт отдельную ветку в ZooKeeper. Журналы двух координаторов
записываются в `hw4/logs/`; повторный запуск заменяет журналы соответствующего режима.

## Отчёт

Для Overleaf загрузить `report.tex` и каталог `screenshots/`, выбрать компилятор pdfLaTeX.
Локальная сборка из `hw4/`: `latexmk -pdf report.tex`.
