# qits-orchestrator-goservice: one static Go binary on UBI minimal.
#
# Build from the repository root:
#
#     docker build -f docker/Dockerfile --build-arg QITS_DOMAIN=<domain> \
#       --secret id=qits-client-id,src=<file> --secret id=qits-client-secret,src=<file> .

ARG QITS_DOMAIN=wohlben.eu
ARG BACKUP_RUNNER_IMAGE=registry.qits.${QITS_DOMAIN}/qits/build-images/backup-runner:2027.102.155945

# --- build: the static binary -----------------------------------------------------------------
FROM registry.qits.${QITS_DOMAIN}/hub/library/golang:1.27 AS build
ARG QITS_DOMAIN
ARG GOPROXY
ARG GONOSUMDB
ENV CGO_ENABLED=0 GOTOOLCHAIN=local
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/root/.cache/go-build \
    --mount=type=cache,target=/go/pkg/mod \
    --mount=type=secret,id=qits-client-id \
    --mount=type=secret,id=qits-client-secret \
    set -eu; \
    GOPROXY="${GOPROXY:-https://registry.qits.$QITS_DOMAIN/artifacts/go/go,https://registry.qits.$QITS_DOMAIN/artifacts/go/golang,off}"; \
    GONOSUMDB="${GONOSUMDB:-qits.$QITS_DOMAIN}"; \
    export GOPROXY GONOSUMDB; \
    id="$(cat /run/secrets/qits-client-id 2>/dev/null || true)"; \
    secret="$(cat /run/secrets/qits-client-secret 2>/dev/null || true)"; \
    if [ -n "$secret" ]; then \
      NETRC=/tmp/qits-netrc; export NETRC; \
      (umask 077; printf 'machine registry.qits.%s login %s password %s\n' \
        "$QITS_DOMAIN" "$id" "$secret" > "$NETRC"); \
    fi; \
    status=0; \
    go mod download || status=$?; \
    rm -f /tmp/qits-netrc; \
    [ "$status" = 0 ] || exit "$status"; \
    GOPROXY=off go build -trimpath -ldflags '-s -w' -o /out/qits-orchestrator-goservice .

# --- runtime ------------------------------------------------------------------------------------
FROM ${BACKUP_RUNNER_IMAGE}
WORKDIR /work

# curl is for the deployer's health check; restic, pg_dump, psql and git run backups and restore tests.
RUN curl --version >/dev/null \
 && restic version >/dev/null \
 && pg_dump --version >/dev/null \
 && psql --version >/dev/null \
 && git --version >/dev/null \
 && adduser -D -u 1001 -G root -H qits

COPY --from=build --chown=1001:root /out/qits-orchestrator-goservice /work/qits-orchestrator-goservice

ENV HOME=/tmp
EXPOSE 8080 443
USER 1001:0
ENTRYPOINT ["/work/qits-orchestrator-goservice"]
