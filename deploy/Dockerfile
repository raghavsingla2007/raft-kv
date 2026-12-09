# raft-kv server image (docs/PLAN.md §3, §9.6, task 6.7): a static Go build
# on a distroless base. Build from the repository root:
#
#   docker build -f deploy/Dockerfile -t raftkv:local .
#
# Base images are pinned by digest (docs/PLAN.md §12); to update one, look
# up the new digest of the tag and change both the tag and the digest.

# Build stage: Go 1.27.4, the version in go.mod and of every results file.
FROM golang:1.27.4-bookworm@sha256:ce59b41415e2524ae99926fe1f37ce48ba8c194dcbd2a56a65436cdcefa2bd34 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/raftkv-server ./cmd/raftkv-server \
 && CGO_ENABLED=0 go build -trimpath -o /out/raftkv ./cmd/raftkv \
 && mkdir -p /data

# Runtime stage: no shell, no package manager; runs as the nonroot user
# (65532). /data is created owned by it, so a named volume mounted there
# starts with the right owner.
FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=build /out/raftkv-server /out/raftkv /usr/local/bin/
COPY --from=build --chown=65532:65532 /data /data
USER 65532:65532
EXPOSE 7000
ENTRYPOINT ["/usr/local/bin/raftkv-server"]
