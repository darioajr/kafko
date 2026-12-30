# Goreleaser dockers_v2 stages binaries under linux/<arch>/kafko in the
# build context, and buildx sets $TARGETPLATFORM during the per-platform
# pass. For local `make docker`, the Makefile mirrors this layout so the
# same Dockerfile works in both flows.

# Alpine ships the CA bundle. Copy it without running target-architecture tools.
FROM docker.io/library/alpine:3.22 AS certs

FROM scratch
ARG TARGETPLATFORM
COPY --from=certs /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY LICENSE THIRD_PARTY_NOTICES /licenses/
COPY ${TARGETPLATFORM}/kafko /kafko
USER 65532:65532
ENTRYPOINT ["/kafko"]
