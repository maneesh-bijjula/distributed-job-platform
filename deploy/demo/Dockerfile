FROM maven:3.9.11-eclipse-temurin-21 AS build
WORKDIR /build
COPY pom.xml .
COPY src/main ./src/main
RUN mvn -B -q -DskipTests package

FROM python:3.12-alpine3.23 AS gateway
COPY deploy/demo/requirements.txt /tmp/
RUN pip install --no-cache-dir --only-binary=:all: --target /gateway -r /tmp/requirements.txt

FROM rabbitmq:4.2-alpine
RUN apk upgrade --no-cache && apk add --no-cache postgresql17 postgresql17-client openjdk21-jre-headless python3 tini bash \
    && echo "[]." > /etc/rabbitmq/enabled_plugins \
    && printf '%s\n' 'listeners.tcp.1 = 127.0.0.1:5672' 'distribution.listener.interface = 127.0.0.1' \
        'vm_memory_high_watermark.absolute = 190MiB' 'disk_free_limit.absolute = 64MiB' \
        > /etc/rabbitmq/conf.d/90-demo.conf
ENV HOME=/var/lib/rabbitmq ERL_EPMD_ADDRESS=127.0.0.1 RABBITMQ_NODENAME=rabbit@localhost \
    RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS="+S 1:1 +A 2 +SDio 1 +SDcpu 1 +sbwt none +sbwtdcpu none +sbwtdio none" \
    PATH="/usr/libexec/postgresql17:/usr/lib/jvm/java-21-openjdk/bin:${PATH}"
COPY --from=gateway /gateway /opt/gateway
ENV PYTHONPATH=/opt/gateway
WORKDIR /app
RUN mkdir /app/template && chown rabbitmq:rabbitmq /app/template
USER rabbitmq
# Pre-initialize an empty cluster. Credentials and service data only exist at runtime.
RUN initdb -D /app/template -E UTF8 --locale=C --auth-local=trust --auth-host=scram-sha-256
COPY --from=build /build/target/distributed-job-platform-0.1.0.jar app.jar
COPY deploy/demo/start.sh deploy/demo/gateway.py ./
COPY deploy/demo/static ./static
EXPOSE 10000
ENTRYPOINT ["/sbin/tini","-g","--","bash","start.sh"]
CMD []
