FROM eclipse-temurin:17-jdk AS builder

# Install curl, git, unzip, gnupg
RUN apt-get update && \
    apt-get install -y curl git unzip gnupg && \
    rm -rf /var/lib/apt/lists/*

# Add official sbt repo
RUN echo "deb https://repo.scala-sbt.org/scalasbt/debian all main" | tee /etc/apt/sources.list.d/sbt.list && \
    curl -sL "https://keyserver.ubuntu.com/pks/lookup?op=get&search=0x99E82A75642AC823" | apt-key add - && \
    apt-get update && \
    apt-get install -y sbt && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY job/build.sbt .
COPY job/project ./project

RUN sbt update

COPY job/src ./src

RUN sbt assembly

FROM flink:2.1.0-scala_2.12-java17

COPY --from=builder /app/target/scala-2.12/job-assembly-0.1.0.jar /opt/flink/usrlib/job-assembly-0.1.0.jar

ENV FLINK_JOB_CLASS=com.github.helkaroui.flinkdemo.BinanceJob

COPY entrypoint.sh /opt/flink/entrypoint.sh
RUN chmod +x /opt/flink/entrypoint.sh

ENTRYPOINT ["/opt/flink/entrypoint.sh"]
