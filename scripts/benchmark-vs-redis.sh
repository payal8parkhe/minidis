#!/usr/bin/env bash
set -euo pipefail

# Head-to-head benchmark: Minidis 3.0 (Virtual Threads) vs Original Redis 7
# Requires: JDK 21+, Maven, and either Docker or a running redis-server on port 6379.

MINIDIS_HOST="${MINIDIS_HOST:-127.0.0.1}"
MINIDIS_PORT="${MINIDIS_PORT:-6380}"
REDIS_HOST="${REDIS_HOST:-127.0.0.1}"
REDIS_PORT="${REDIS_PORT:-6379}"
CLIENTS="${CLIENTS:-64}"
OPS="${OPS:-2000}"
PIPELINE="${PIPELINE:-16}"

echo "[1/3] Building Minidis JAR..."
mvn -q -DskipTests package

echo "[2/3] Running Minidis 3-Way JVM Concurrency Engine Comparison (Virtual Threads vs NIO Event Loop vs Platform Pool)..."
java -cp target/minidis-1.0-SNAPSHOT.jar com.you.minidis.benchmark.BenchmarkClient --compare-engines "$CLIENTS" "$OPS" "$PIPELINE"

if command -v redis-cli >/dev/null 2>&1 && redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" PING >/dev/null 2>&1; then
    echo "[3/3] Original Redis detected at ${REDIS_HOST}:${REDIS_PORT} — running head-to-head benchmark..."
    java -cp target/minidis-1.0-SNAPSHOT.jar com.you.minidis.benchmark.BenchmarkClient \
        --compare-redis "$MINIDIS_HOST" "$MINIDIS_PORT" "$REDIS_HOST" "$REDIS_PORT" "$CLIENTS" "$OPS" "$PIPELINE"

    if command -v redis-benchmark >/dev/null 2>&1; then
        echo ""
        echo "=== Official redis-benchmark: Minidis (${MINIDIS_PORT}) ==="
        redis-benchmark -h "$MINIDIS_HOST" -p "$MINIDIS_PORT" -t ping,set,get,incr,lpush,rpush,hset,sadd,zadd -c "$CLIENTS" -n 100000 -P "$PIPELINE" -q
        echo ""
        echo "=== Official redis-benchmark: Original Redis (${REDIS_PORT}) ==="
        redis-benchmark -h "$REDIS_HOST" -p "$REDIS_PORT" -t ping,set,get,incr,lpush,rpush,hset,sadd,zadd -c "$CLIENTS" -n 100000 -P "$PIPELINE" -q
    fi
else
    echo "[3/3] Original Redis not running at ${REDIS_HOST}:${REDIS_PORT}."
    echo "      Start both side-by-side with: docker compose up -d"
    echo "      Then re-run this script for live head-to-head Redis 7 numbers!"
fi
