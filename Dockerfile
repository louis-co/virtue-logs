# BuildKit provides the build and target platforms without an emulator.
FROM --platform=$BUILDPLATFORM golang:1.26.12-bookworm@sha256:d82c8c8dab5c865232fec0667bc1d1e7796800739ec1cac0c9ba88dd744adeb0 AS build
WORKDIR /workspace
ENV HOME=/tmp GOTOOLCHAIN=local GOMODCACHE=/tmp/modules GOCACHE=/tmp/build-cache CGO_ENABLED=0
USER 65532:65532
COPY --chown=65532:65532 go.mod go.sum ./
# Optional non-secret module mirror for isolated builders.
ARG GOPROXY
RUN go mod download && go mod verify
COPY --chown=65532:65532 cmd/open-vlogs/ ./cmd/open-vlogs/
COPY --chown=65532:65532 cmd/ovagent/ ./cmd/ovagent/
COPY --chown=65532:65532 internal/ ./internal/
ARG TARGETOS
ARG TARGETARCH
RUN --network=none test "$TARGETOS" = linux \
    && mkdir -p /tmp/out /tmp/rootfs/data /tmp/rootfs/tmp \
    && chmod 0700 /tmp/rootfs/data /tmp/rootfs/tmp \
    && GOOS="$TARGETOS" GOARCH="$TARGETARCH" go build \
        -mod=readonly -trimpath -buildvcs=false -tags=netgo,osusergo,timetzdata \
        -ldflags="-s -w -buildid=" -o /tmp/out/ ./cmd/open-vlogs ./cmd/ovagent

FROM scratch AS runtime
LABEL org.opencontainers.image.licenses="MIT"
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build --chown=65532:65532 /tmp/rootfs/ /
USER 65532:65532
WORKDIR /data
ENV HOME=/tmp
STOPSIGNAL SIGTERM

FROM runtime AS agent
COPY --from=build /tmp/out/ovagent /usr/local/bin/ovagent
EXPOSE 9429
HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
    CMD ["/usr/local/bin/ovagent", "-healthcheck", "-httpListenAddr=127.0.0.1:9429"]
ENTRYPOINT ["/usr/local/bin/ovagent"]
CMD ["-help"]

FROM runtime AS server
COPY --from=build /tmp/out/open-vlogs /usr/local/bin/open-vlogs
EXPOSE 9428
HEALTHCHECK --interval=15s --timeout=5s --start-period=30s --retries=3 \
    CMD ["/usr/local/bin/open-vlogs", "-healthcheck", "-httpListenAddr=127.0.0.1:9428"]
ENTRYPOINT ["/usr/local/bin/open-vlogs"]
CMD ["-httpListenAddr=:9428", "-storageDataPath=/data", "-demo.disable", "-internalinsert.disable", "-internalselect.disable"]
