#!/usr/bin/env bash
# Dựng PostgreSQL, Redis standalone và Redis Cluster (3 node) trên máy, không cần Docker.
# Cần: initdb/pg_ctl, redis-server, redis-cli. Kafka do shopdemo nhúng sẵn.
#   scripts/local-infra.sh up | down
set -euo pipefail
cd "$(dirname "$0")/.."
D="$PWD/.local"
export PATH="$PATH:$(ls -d /usr/lib/postgresql/*/bin 2>/dev/null | tail -1)"
as() { # PostgreSQL từ chối chạy bằng root
  if [ "$(id -u)" = 0 ]; then setpriv --reuid=postgres --regid=postgres --clear-groups env PATH="$PATH" "$@"; else "$@"; fi
}
case "${1:-up}" in
up)
  mkdir -p "$D"
  PGD="${SOAT_PGDATA:-$D/pg}"
  if [ ! -f "$PGD/PG_VERSION" ]; then
    mkdir -p "$PGD"; [ "$(id -u)" = 0 ] && chown postgres:postgres "$PGD"
    PW="$(mktemp)"; echo soat_local > "$PW"; chmod 644 "$PW"
    as initdb -D "$PGD" -U soat -A scram-sha-256 --pwfile="$PW" -E UTF8 >/dev/null; rm -f "$PW"
  fi
  as pg_ctl -D "$PGD" status >/dev/null 2>&1 ||
    as pg_ctl -D "$PGD" -w -l "$PGD/server.log" -o "-c listen_addresses=127.0.0.1 -c unix_socket_directories='' -p 5432" start >/dev/null
  redis() { # port, thêm tham số
    local p=$1; shift; mkdir -p "$D/redis-$p"
    redis-cli -p "$p" ping >/dev/null 2>&1 ||
      redis-server --port "$p" --bind 127.0.0.1 --daemonize yes --dir "$D/redis-$p" --pidfile "$D/redis-$p/pid" --save "" "$@" >/dev/null
  }
  redis 6379
  for p in 7001 7002 7003; do redis $p --cluster-enabled yes --cluster-config-file nodes.conf; done
  sleep 1
  if ! redis-cli -p 7001 cluster info | grep -q cluster_state:ok; then
    redis-cli --cluster create 127.0.0.1:7001 127.0.0.1:7002 127.0.0.1:7003 --cluster-yes >/dev/null
    until redis-cli -p 7001 cluster info | grep -q cluster_state:ok; do sleep 0.3; done
  fi
  echo "Sẵn sàng: PostgreSQL :5432, Redis :6379, Redis Cluster :7001-7003"
  ;;
down)
  for p in 6379 7001 7002 7003; do [ -f "$D/redis-$p/pid" ] && redis-cli -p $p shutdown nosave 2>/dev/null || true; done
  as pg_ctl -D "${SOAT_PGDATA:-$D/pg}" -m fast stop >/dev/null 2>&1 || true
  echo "Đã tắt"
  ;;
*) echo "Cách dùng: $0 up|down"; exit 2 ;;
esac
