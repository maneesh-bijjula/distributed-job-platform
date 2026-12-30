#!/usr/bin/env bash
set -euo pipefail
umask 077
run=$(mktemp -d)
export RABBITMQ_MNESIA_BASE="$run/broker" RABBITMQ_DEFAULT_USER=demo
export RABBITMQ_DEFAULT_PASS=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
export RABBITMQ_USER=demo RABBITMQ_PASSWORD="$RABBITMQ_DEFAULT_PASS" RABBITMQ_HOST=127.0.0.1
export DATABASE_URL=jdbc:postgresql://127.0.0.1:5432/jobs DATABASE_USER=jobs
export DATABASE_PASSWORD=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
export JOB_BOOTSTRAP_API_KEY="jpk_$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')"
export WORKER_CONCURRENCY=1 JOB_DB_POOL_SIZE=4 JOB_WORKER_PREFETCH=1 JOB_MONITOR_THREADS=1
export JOB_DISPATCH_DELAY_MS=500 JOB_DISPATCH_BATCH_SIZE=5 SERVER_ADDRESS=127.0.0.1 SERVER_PORT=8080
export SERVER_TOMCAT_THREADS_MAX=8 SERVER_TOMCAT_THREADS_MIN_SPARE=1

# Any child exiting ends the instance. tini forwards signals to the process group.
python3 gateway.py &
rabbitmq-server &
cp -R /app/template "$run/db"
postgres -D "$run/db" -k "$run" -h 127.0.0.1 -c shared_buffers=12MB -c max_connections=12 \
    -c work_mem=1MB -c jit=off -c max_wal_size=128MB -c min_wal_size=32MB &
for i in {1..120}; do
    pg_isready -q -h "$run" -d postgres && break
    sleep 0.5
done
psql -h "$run" -d postgres -v ON_ERROR_STOP=1 <<SQL
CREATE USER jobs PASSWORD '$DATABASE_PASSWORD';
CREATE DATABASE jobs OWNER jobs;
SQL
for i in {1..360}; do
    if (true > /dev/tcp/127.0.0.1/5672) 2>/dev/null; then break; fi
    sleep 0.5
done
(( i < 360 )) || exit 1
java -XX:ActiveProcessorCount=1 -XX:+UseSerialGC -XX:TieredStopAtLevel=1 -XX:+ExitOnOutOfMemoryError \
    -Xms32m -Xmx110m -Xss512k -XX:ReservedCodeCacheSize=32m -jar app.jar &
wait -n
exit 1
