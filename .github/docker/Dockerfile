# syntax=docker/dockerfile:1
FROM ubuntu:22.04 AS builder

ARG DEBIAN_FRONTEND=noninteractive
ENV TZ=Etc/UTC

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
      python3 curl lsb-release python3-dev libc6-dev libidn11-dev libaio1 libaio-dev libgcc-11-dev binutils tree git

COPY ydbd/ /ydbwork/ydbd/
WORKDIR /ydbwork/ydbd/
RUN ./ya make --build=minsizerel -T -DFORCE_VCS_INFO_UPDATE -DNO_EXPORT_DYNAMIC_SYMBOLS=yes \
      -C ydb/apps/ydbd/ydbd \
      -o /ydbwork/out/ \
    && /ydbwork/out/ydb/apps/ydbd/ydbd -V \
    && tree /ydbwork/out/ \
    && strip /ydbwork/out/ydb/apps/ydbd/ydbd \
    && rm -rf ~/.ya  || echo 'unable to delete ~/.ya' # for reduce cache size

COPY cli/ /ydbwork/cli/
WORKDIR /ydbwork/cli/
RUN ./ya make --build=minsizerel -T -DNO_EXPORT_DYNAMIC_SYMBOLS=yes \
      -C ydb/apps/ydb/ydb \
      -o /ydbwork/out/ \
    && /ydbwork/out/ydb/apps/ydb/ydb version \
    && tree /ydbwork/out/ \
    && strip /ydbwork/out/ydb/apps/ydb/ydb \
    && rm -rf ~/.ya  || echo 'unable to delete ~/.ya' # for reduce cache size

COPY local_ydb/ /ydbwork/local_ydb/
WORKDIR /ydbwork/local_ydb/
RUN ./ya make --build=minsizerel -T -DNO_EXPORT_DYNAMIC_SYMBOLS=yes \
      -C ydb/public/tools/local_ydb/local_ydb \
      -o /ydbwork/out/ \
    && tree /ydbwork/out/ \
    && strip /ydbwork/out/ydb/public/tools/local_ydb/local_ydb \
    && rm -rf ~/.ya  || echo 'unable to delete ~/.ya' # for reduce cache size

FROM ubuntu:22.04
RUN apt-get update  \
    && apt-get install --no-install-recommends -y libidn12 libaio1 jq util-linux \
    && rm -rf /var/lib/apt/lists/*

RUN mkdir -p /ydb_data && mkdir -p /ydb_certs
RUN mkdir -p /ydb_data/cluster/kikimr_configs \
    && touch /ydb_data/cluster/kikimr_configs/config.yaml

COPY main/.github/docker/files/ /
RUN chmod +x /health_check /initialize_local_ydb
COPY --from=builder \
    /ydbwork/out/ydb/apps/ydbd/ydbd \
    /ydbwork/out/ydb/apps/ydb/ydb \
    /ydbwork/out/ydb/public/tools/local_ydb/local_ydb \
    /

# Persist the setting in the image so it also applies when /ydb is used
# as an overridden entrypoint.
RUN /ydb version --disable-checks

# pass envs to container runtime
ENV GRPC_PORT=2136
ENV GRPC_TLS_PORT=2135
ENV MON_PORT=8765
ENV YDB_KAFKA_PROXY_PORT=9092

EXPOSE ${GRPC_TLS_PORT}
EXPOSE ${GRPC_PORT}
EXPOSE ${MON_PORT}
EXPOSE ${YDB_KAFKA_PROXY_PORT}

HEALTHCHECK --start-period=15s --interval=15s --start-interval=1s --timeout=12s --retries=3 CMD ["/health_check"]

ENTRYPOINT ["bash", "/initialize_local_ydb"]
