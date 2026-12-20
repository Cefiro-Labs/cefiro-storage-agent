# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e

# Parametrización de release de Ceph y distribución Debian/Ubuntu.
#
# CEPH_RELEASE=tentacle (v20) — la release del clúster que el agente monitoriza
# (verificado en vivo: quay.io/ceph/ceph:v20.2.1). Antes era reef (v18), dos
# releases por detrás. Requiere go-ceph >= v0.36 (v0.35 solo declaraba
# quincy/reef/squid); agent/go.mod fija v0.41.0, cuya matriz es squid+tentacle.
#
# Esta librados 20.2.4 también monitoriza clústeres Umbrella (v21): certificada
# en un clúster de laboratorio el 2026-10-30 (fila 'library' 20.2 = {v20, v21}).
# No pasar a umbrella 21.2.0-1noble: su cliente revienta al conectar en CPUs
# sin PCLMULQDQ (crc32c de ISA-L), sea cual sea la versión del clúster.
#
# Ubuntu 24.04 (noble): Ceph publica 20.2.4-1noble, comprobado el 2026-09-07.
# Mantener codename, base y versión de paquetes alineados. Los paquetes salen
# del repositorio de esa versión (debian-20.2.4), no del canal debian-tentacle:
# el canal solo indexa el último punto de la release, y al publicar 20.2.5 dejó
# de servir 20.2.4 y rompió todo build de esta imagen (2026-11-03). Antes de
# actualizar, las versiones publicadas:
#   https://download.ceph.com/debian-tentacle/dists/
# El target runtime-ceph-debian conserva su nombre por compatibilidad con CI.
#
# builder y runtime comparten BASE_IMAGE a propósito: el binario es CGO y se
# enlaza dinámicamente contra la glibc/libstdc++ de la etapa de build.
ARG CEPH_RELEASE=tentacle
ARG DEB_CODENAME=noble
ARG BASE_IMAGE=ubuntu:24.04@sha256:008173c23f95b170204355c12626cb5a965d779a7e1283b09e9cffbb1bf33ca3
ARG CEPH_PACKAGE_VERSION=20.2.4-1noble

# Build stage sobre Debian/Ubuntu minimal, Ceph siempre habilitado
FROM ${BASE_IMAGE} AS builder
ARG CEPH_RELEASE
ARG CEPH_PACKAGE_VERSION
ARG DEB_CODENAME

# Herramientas base, Go y librerías de desarrollo de Ceph (APT)
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
      ca-certificates \
      curl \
      tar \
      gzip \
      git \
      gcc \
      libc6-dev \
      make \
      pkg-config \
      gnupg \
      dirmngr \
      thrift-compiler \
      libpmemobj-dev \
      libpmem-dev \
    && rm -rf /var/lib/apt/lists/* \
    || (apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates \
      curl \
      tar \
      gzip \
      git \
      gcc \
      libc6-dev \
      make \
      pkg-config \
      gnupg \
      dirmngr \
      thrift-compiler \
    && rm -rf /var/lib/apt/lists/* \
    && echo "Librerías pmem-dev no disponibles, continuando sin ellas")

# Instalar Go - operación más estable para cache.
# Mantener alineado con go.mod y el toolchain de CI. Los parches importan:
# 1.25.10 arrastraba 4 CVEs alcanzables desde el agente — GO-2026-5856
# (crypto/tls), GO-2026-5039 (net/textproto), GO-2026-5038 (mime) y
# GO-2026-5037 (crypto/x509). Verificar con:
#   GOTOOLCHAIN=go<VERSION> govulncheck ./...
# desde agent/, porque el toolchain local del desarrollador NO es este.
ARG GO_VERSION=1.27.5
ARG TARGETARCH
RUN set -eux; \
    for i in 1 2 3; do \
        curl -fsSL --connect-timeout 30 --max-time 300 https://go.dev/dl/go${GO_VERSION}.linux-${TARGETARCH}.tar.gz -o /tmp/go.tgz && break || \
        (echo "Intento $i fallido, reintentando..." && sleep 5); \
    done; \
    case "${GO_VERSION}/${TARGETARCH}" in \
      1.27.5/amd64) GO_SHA256=174b28eaedab04ef98bf14ee72d24122d14f66fcde618c76028b61d9f88fff91 ;; \
      1.27.5/arm64) GO_SHA256=6646f0fca41f88090aef3ebbfc2b93a80b33c329f16f8a140302809eea0ebbdb ;; \
      *) echo "Unsupported Go version/architecture: update the verified checksum pins" >&2; exit 1 ;; \
    esac; \
    echo "${GO_SHA256}  /tmp/go.tgz" | sha256sum -c -; \
    tar -C /usr/local -xzf /tmp/go.tgz; \
    rm /tmp/go.tgz
ENV PATH=/usr/local/go/bin:${PATH} GOPATH=/go

# Configurar repositorio oficial de Ceph para Debian/Ubuntu (${CEPH_RELEASE}) y claves GPG
RUN set -eux; \
    mkdir -p /usr/share/keyrings; \
    curl -fsSL https://download.ceph.com/keys/release.asc | gpg --dearmor -o /usr/share/keyrings/ceph.gpg; \
    # Exigir el repo del codename pedido. NO caer de vuelta a otro codename: una
    # fuente apt ajena a la base instala librados enlazado contra otra
    # glibc/libstdc++ (y trixie, además, cruzó la transición time_t de 64 bits),
    # que es exactamente el fallo silencioso que este repo persigue.
    # --retry separa un 404 real de un corte de red.
    CEPH_REPO="https://download.ceph.com/debian-${CEPH_PACKAGE_VERSION%%-*}"; \
    REPO_URL="${CEPH_REPO}/dists/${DEB_CODENAME}/Release"; \
    curl -fsSL --retry 3 --retry-connrefused --connect-timeout 15 --max-time 60 --head "${REPO_URL}" >/dev/null \
      || { echo "ERROR: Ceph no publica ${CEPH_PACKAGE_VERSION%%-*} para '${DEB_CODENAME}' (${REPO_URL})." >&2; \
        echo "Codenames de debian-${CEPH_RELEASE} ahora mismo:" \
          $(curl -fsSL --max-time 30 "https://download.ceph.com/debian-${CEPH_RELEASE}/dists/" \
            | sed -n 's|.*href="\([a-z]*\)/".*|\1|p') >&2; \
        exit 1; }; \
    echo "deb [signed-by=/usr/share/keyrings/ceph.gpg] ${CEPH_REPO}/ ${DEB_CODENAME} main" > /etc/apt/sources.list.d/ceph.list; \
    apt-get update; \
    apt-get install -y --no-install-recommends \
      librados-dev=${CEPH_PACKAGE_VERSION} \
      librbd-dev=${CEPH_PACKAGE_VERSION}; \
    rm -rf /var/lib/apt/lists/*

RUN dpkg-query -W -f='${Package}=${Version}\n' librados2 librbd1 > /native-packages.lock

# Acelerar resolución de módulos con BuildKit
WORKDIR /app
COPY go.work go.work.sum* ./
COPY agent/go.mod agent/go.sum* ./agent/
COPY protocol/go.mod protocol/go.sum* ./protocol/

# Set ownership while creating the module cache. Moving/chowning it in the
# test stage would copy the entire cache into another image layer.
RUN cd /app/agent && go mod download \
    && cd /app/protocol && go mod download \
    && chown -R 1000:1000 /go

# Copiar el resto del código
COPY protocol ./protocol
COPY agent ./agent

FROM builder AS test
RUN mkdir -p /home/ci \
    && chown -R 1000:1000 /app /home/ci
ENV HOME=/home/ci
USER 1000:1000
WORKDIR /app
CMD ["bash", "-c", "cd /app/protocol && go vet ./... && go test -race -count=1 ./... && cd /app/agent && go vet ./... && go test -race -timeout 30m -tags ceph,integration -count=1 ./..."]

FROM builder AS compile
# Git SHA of the build, passed from CI. Embedded into the binary (below) so the
# build command differs per commit — this defeats any stale build-cache reuse
# that could otherwise ship an old binary under a new tag — and so the running
# agent can report exactly which commit it is (logged at startup).
ARG GIT_SHA=dev
ARG APP_VERSION

# Build dentro del módulo agent usando el workspace de Go (siempre con Ceph y CGO)
WORKDIR /app/agent
# CI supplies agent/VERSION. Local builds without APP_VERSION read the same file.
# Reject missing or malformed versions instead of shipping an unidentified agent.
#
# CEPH_LIB_RELEASE se mide del paquete librados-dev realmente instalado arriba
# (p.ej. "20.2.4-1~bpo12+1" -> "20.2.4"), NO del ARG CEPH_RELEASE: el ARG es un
# codename ("tentacle") y el gate del API compara versiones. Es el dato que
# distingue dos builds con el MISMO APP_VERSION enlazados contra releases de
# Ceph distintos — el caso real que dejó a un agente 1.0.0 con librados v19
# incapaz de parsear una clave CephX AES256K tras rotarla en un clúster v20.
# Se exige no vacío por la misma razón que APP_VERSION: sin dato, el gate no
# puede juzgar y el fallo vuelve a ser silencioso.
RUN --mount=type=cache,target=/root/.cache/go-build \
    set -eu; \
    APP_VERSION="${APP_VERSION:-$(cat /app/agent/VERSION 2>/dev/null | tr -d '[:space:]')}"; \
    printf '%s\n' "${APP_VERSION}" | grep -Eq '^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$' \
      || { echo "ERROR: APP_VERSION must be a plain SemVer." >&2; exit 1; }; \
    CEPH_LIB_RELEASE="$(dpkg-query -W -f='${Version}' librados-dev | sed 's/[-+~].*//')"; \
    [ -n "${CEPH_LIB_RELEASE}" ] \
      || { echo "ERROR: no se pudo leer la versión de librados-dev;" \
        "no se puede sellar la release de Ceph del agente." >&2; exit 1; }; \
    echo "Sellando agente: APP_VERSION=${APP_VERSION} CEPH_LIB_RELEASE=${CEPH_LIB_RELEASE}"; \
    CGO_ENABLED=1 GOOS=linux go build -trimpath -buildvcs=false \
    -ldflags="-w -s -X main.gitSHA=${GIT_SHA} -X main.AppVersion=${APP_VERSION} \
    -X main.CephLibRelease=${CEPH_LIB_RELEASE}" \
    -tags "ceph" -o /cefiro-storage-agent ./cmd/server

# The runtime installs the native packages itself. Copying only ldd output
# loses dpkg ownership/version metadata and makes image vulnerability scans
# blind to Ceph and its transitive dependencies.
FROM ${BASE_IMAGE} AS runtime-ceph-debian
ARG CEPH_RELEASE
ARG CEPH_PACKAGE_VERSION
ARG DEB_CODENAME
# Bootstrap trust from Debian's signed HTTP archive before adding HTTPS Ceph.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /usr/share/keyrings/ceph.gpg /usr/share/keyrings/ceph.gpg
COPY --from=builder /etc/apt/sources.list.d/ceph.list /etc/apt/sources.list.d/ceph.list
COPY --from=builder /native-packages.lock /usr/share/cefiro/native-packages.lock
# CI passes the current UTC day so this layer is rebuilt at least daily: a
# cached upgrade would otherwise keep shipping packages Ubuntu already fixed
# (and Trivy rejects them) until the weekly no-cache build.
ARG SECURITY_UPDATES_DAY=unset
RUN apt-get update \
    && apt-get upgrade -y \
    && apt-get install -y --no-install-recommends ca-certificates $(cat /usr/share/cefiro/native-packages.lock) \
    && rm -rf /var/lib/apt/lists/*
# The fixed-UID agent needs no login or account editors (CVE-2026-150246).
# Ubuntu marks login essential. libibverbs1 depends on adduser to create the
# rdma group in postinst. Verify that step before purging the tools and keep
# all package operations above this point: the final image is runtime-only.
RUN getent group rdma >/dev/null \
    && dpkg --purge --force-remove-essential --ignore-depends=adduser login passwd adduser
COPY --from=compile /cefiro-storage-agent /usr/local/bin/cefiro-storage-agent
# Fail the build for a missing ABI dependency, before shipping a crash-loop.
RUN ldd /usr/local/bin/cefiro-storage-agent > /tmp/agent-libraries \
    && ! grep -q 'not found' /tmp/agent-libraries \
    && rm /tmp/agent-libraries
ENV SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt
USER 65532:65532
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/cefiro-storage-agent"]
