# syntax=docker/dockerfile:1
FROM --platform=$BUILDPLATFORM ubuntu:22.04 AS build-base

ARG DEBIAN_FRONTEND=noninteractive
ENV TZ=Etc/UTC

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
      python3 curl lsb-release python3-dev libc6-dev libidn11-dev libaio1 libaio-dev libgcc-11-dev tree git

FROM build-base AS build-amd64
ENV YA_PLATFORM=DEFAULT-LINUX-X86_64

FROM build-base AS build-arm64
ENV YA_PLATFORM=DEFAULT-LINUX-AARCH64

FROM build-${TARGETARCH} AS builder
COPY ydbd/ /ydbwork/ydbd/
WORKDIR /ydbwork/ydbd/
RUN --mount=type=cache,target=/root/.ya \
    ./ya make --target-platform="$YA_PLATFORM" -r -T -DFORCE_VCS_INFO_UPDATE \
      -C ydb/apps/ydbd/ydbd \
      -o /ydbwork/out/ \
    && tree /ydbwork/out/ \
    && ./ya tool strip /ydbwork/out/ydb/apps/ydbd/ydbd

COPY cli/ /ydbwork/cli/
WORKDIR /ydbwork/cli/
RUN --mount=type=cache,target=/root/.ya \
    ./ya make --target-platform="$YA_PLATFORM" -r -T \
      -C ydb/apps/ydb/ydb \
      -o /ydbwork/out/ \
    && tree /ydbwork/out/ \
    && ./ya tool strip /ydbwork/out/ydb/apps/ydb/ydb

COPY local_ydb/ /ydbwork/local_ydb/
WORKDIR /ydbwork/local_ydb/
RUN --mount=type=cache,target=/root/.ya \
    ./ya make --target-platform="$YA_PLATFORM" -r -T \
      -C ydb/public/tools/local_ydb/local_ydb \
      -o /ydbwork/out/ \
    && tree /ydbwork/out/ \
    && ./ya tool strip /ydbwork/out/ydb/public/tools/local_ydb/local_ydb

FROM scratch AS binaries
ARG TARGETARCH
COPY --from=builder \
    /ydbwork/out/ydb/apps/ydbd/ydbd \
    /ydbwork/out/ydb/apps/ydb/ydb \
    /ydbwork/out/ydb/public/tools/local_ydb/local_ydb \
    /${TARGETARCH}/

FROM ubuntu:22.04
RUN apt-get update  \
    && apt-get install --no-install-recommends -y libidn12 libaio1 jq util-linux \
    && rm -rf /var/lib/apt/lists/*

RUN mkdir -p /ydb_data && mkdir -p /ydb_certs
RUN mkdir -p /ydb_data/cluster/kikimr_configs \
    && touch /ydb_data/cluster/kikimr_configs/config.yaml

COPY main/.github/docker/files/ /
RUN chmod +x /health_check /initialize_local_ydb
ARG TARGETARCH
COPY --from=binaries --chmod=755 /${TARGETARCH}/ydbd /${TARGETARCH}/ydb /${TARGETARCH}/local_ydb /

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
