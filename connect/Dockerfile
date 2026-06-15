FROM quay.io/debezium/connect:2.7
USER root
RUN curl -sSL -o /opt/jmx_prometheus_javaagent.jar \
    https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/0.20.0/jmx_prometheus_javaagent-0.20.0.jar && \
    chmod 644 /opt/jmx_prometheus_javaagent.jar
USER kafka
