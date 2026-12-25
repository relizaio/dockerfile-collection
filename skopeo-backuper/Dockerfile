# skopeo and kubectl are compiled here instead of being taken from the Alpine
# package and from dl.k8s.io. Both published binaries are built with a Go
# toolchain whose stdlib carries advisories (1.27.4 and 1.26.11), and both
# releases pin Go modules with published fixes (x/net, x/crypto, otel, go-jose).
# `go install pkg@version` cannot override a dependency of the installed module,
# so each tool is built through a throwaway wrapper module that requires the
# tagged release and raises those modules by minimum version selection. The
# sources are the unmodified release modules, checked against sum.golang.org.
FROM --platform=$BUILDPLATFORM golang:1.26.12-alpine3.25@sha256:4d2cf55d41880773be5cf6ad35fbdd53d3555d44e476a7892594482eac973bbe AS go-base
ENV CGO_ENABLED=0
ENV XNET_VERSION="0.64.0"
ENV XCRYPTO_VERSION="0.61.0"
ENV OTEL_VERSION="1.47.0"
ENV GO_JOSE_VERSION="4.1.9"

# containers_image_openpgp selects the pure Go OpenPGP implementation, which is
# upstream's option for a static binary without gpgme.
FROM go-base AS skopeo-builder
ARG TARGETOS
ARG TARGETARCH
ENV SKOPEO_VERSION="1.25.2"
WORKDIR /tools/skopeo-build
RUN go mod init skopeo-build \
    && go get -tool go.podman.io/skopeo/cmd/skopeo@v${SKOPEO_VERSION} \
    && go get golang.org/x/net@v${XNET_VERSION} \
        golang.org/x/crypto@v${XCRYPTO_VERSION} \
        go.opentelemetry.io/otel@v${OTEL_VERSION} \
        go.opentelemetry.io/otel/trace@v${OTEL_VERSION} \
        github.com/go-jose/go-jose/v4@v${GO_JOSE_VERSION} \
    && GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" \
        -tags "containers_image_openpgp exclude_graphdriver_btrfs" \
        -o /tools/skopeo go.podman.io/skopeo/cmd/skopeo \
    && go version -m /tools/skopeo | grep -q "go.podman.io/skopeo[[:space:]]*v${SKOPEO_VERSION}[[:space:]]" \
    && go version -m /tools/skopeo | grep -q "golang.org/x/net[[:space:]]*v${XNET_VERSION}[[:space:]]"

# k8s.io/kubernetes cannot be required from another module (it depends on local
# replace directives), so kubectl is built from the published k8s.io/kubectl
# module of the same release; kubectl/main.go is upstream's cmd/kubectl/kubectl.go.
FROM go-base AS kubectl-builder
ARG TARGETOS
ARG TARGETARCH
# kubectl v1.X.Y is published as Go module v0.X.Y
ENV KUBECTL_VERSION="1.36.8"
ENV KUBECTL_GIT_COMMIT="1abd67dc4ffb0df7ceec088d2235ed34f0e2f398"
ENV KUBECTL_BUILD_DATE="2026-12-08T22:09:26Z"
WORKDIR /tools/kubectl-build
COPY kubectl/main.go ./
RUN KUBE_MODULE_VERSION="v0.${KUBECTL_VERSION#1.}" \
    && KUBE_MINOR="$(echo ${KUBECTL_VERSION} | cut -d. -f2)" \
    && V=k8s.io/component-base/version \
    && go mod init kubectl-build \
    && go get k8s.io/kubectl/pkg/cmd@${KUBE_MODULE_VERSION} \
        k8s.io/component-base/cli@${KUBE_MODULE_VERSION} \
        k8s.io/client-go/plugin/pkg/client/auth@${KUBE_MODULE_VERSION} \
        golang.org/x/net@v${XNET_VERSION} \
        go.opentelemetry.io/otel@v${OTEL_VERSION} \
        go.opentelemetry.io/otel/trace@v${OTEL_VERSION} \
    && GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath \
        -ldflags="-s -w -X ${V}.gitVersion=v${KUBECTL_VERSION} -X ${V}.gitMajor=1 -X ${V}.gitMinor=${KUBE_MINOR} -X ${V}.gitCommit=${KUBECTL_GIT_COMMIT} -X ${V}.gitTreeState=clean -X ${V}.buildDate=${KUBECTL_BUILD_DATE}" \
        -o /tools/kubectl . \
    && go version -m /tools/kubectl | grep -q "k8s.io/kubectl[[:space:]]*${KUBE_MODULE_VERSION}[[:space:]]" \
    && go version -m /tools/kubectl | grep -q "golang.org/x/net[[:space:]]*v${XNET_VERSION}[[:space:]]"

# Same Alpine release as the runtime image, since the AWS CLI executable bundles
# this image's Python and links against musl.
FROM python:3.13.18-alpine3.25@sha256:2dafa4c95926379dcc636436837cce19e084c7c42cf65f141e011529febca06e AS aws-builder

ARG AWS_CLI_VERSION=2.44.0
# apk upgrade: PyInstaller copies shared libraries from this stage into the bundle
RUN apk upgrade --no-cache && apk add --no-cache git unzip groff build-base libffi-dev cmake
RUN git clone --single-branch --depth 1 -b ${AWS_CLI_VERSION} https://github.com/aws/aws-cli.git

WORKDIR /aws-cli
RUN ./configure --with-install-type=portable-exe --with-download-deps
RUN make
RUN make install

RUN find /usr/local/lib/aws-cli/awscli/data -name completions-1*.json -delete
RUN find /usr/local/lib/aws-cli/awscli/botocore/data -name examples-1.json -delete
RUN (cd /usr/local/lib/aws-cli; for a in *.so*; do test -f /lib/$a && rm $a; done) || true
RUN aws --version

# The runtime filesystem is assembled on Alpine and then flattened into a single
# layer. In a layered image the packages replaced by `apk upgrade` still ship in
# the base layer, and an all-layers SBOM (which CI produces) reports them.
# The apk database is kept, so scanners still see every package.
FROM alpine:3.25.1@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e AS rootfs
# container-libs provides /etc/containers (policy.json, registries.conf) for skopeo
RUN apk upgrade --no-cache \
    && apk add --no-cache container-libs openssl ca-certificates \
    && adduser -u 1000 -D apprunner
COPY --from=aws-builder /usr/local/lib/aws-cli/ /usr/local/lib/aws-cli/
COPY --from=skopeo-builder /tools/skopeo /usr/local/bin/skopeo
COPY --from=kubectl-builder --chown=1000:1000 /tools/kubectl /usr/local/bin/kubectl
COPY --chown=apprunner:apprunner ./entrypoint.sh /entrypoint.sh
# aws is owned by root and chmod follows the symlink, so it needs the world
# execute bit: with 0550 apprunner cannot run it and every upload fails. The
# checks run as apprunner to catch that at build time.
RUN ln -s /usr/local/lib/aws-cli/aws /usr/local/bin/aws \
    && chmod 0550 /usr/local/bin/kubectl /entrypoint.sh \
    && chmod 0555 /usr/local/bin/skopeo /usr/local/bin/aws \
    && su apprunner -c "skopeo --version && aws --version && kubectl version --client"

FROM scratch AS deliverable
COPY --from=rootfs / /
ENV PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

ARG CI_ENV=noci
ARG GIT_COMMIT=git_commit_undefined
ARG GIT_BRANCH=git_branch_undefined
ARG VERSION=not_versioned
ENV AWSCLI_VERSION="2.44.0"
ENV KUBECTL_VERSION="1.36.8"

LABEL org.opencontainers.image.vendor="Reliza Incorporated"
LABEL org.opencontainers.image.title="Skopeo Backuper"
LABEL org.opencontainers.image.source="https://github.com/relizaio/dockerfile-collection"
LABEL org.opencontainers.image.license="MIT"
LABEL org.opencontainers.image.url="https://reliza.io"
LABEL org.opencontainers.image.base.name="registry.relizahub.com/library/skopeo-backuper"
LABEL org.opencontainers.image.revision=$GIT_COMMIT
LABEL git_branch=$GIT_BRANCH
LABEL ci_environment=$CI_ENV
LABEL org.opencontainers.image.version=$VERSION

USER apprunner

ENTRYPOINT ["/entrypoint.sh"]
