FROM registry.suse.com/bci/golang:1.26.4@sha256:ecc1daa80df30a631d1e57ae512b9b2e2d99dcf8a8f77b8dadbbf8f73aa7852f AS build
ARG VERSION=dev
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/pvc-resizer ./cmd/pvc-resizer

FROM registry.suse.com/bci/bci-micro:16.1@sha256:fefab9e733eb35ae19294ed3db2a408794f297d765c472199a1cac0ec00f39af
COPY --from=build /out/pvc-resizer /usr/local/bin/pvc-resizer
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/pvc-resizer"]
