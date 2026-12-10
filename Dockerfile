# Build: docker build -t rookguard:dev .
# With a binary built on the host (CGO_ENABLED=0 go build -o bin/rookguard ./cmd/rookguard):
#   docker build --target prebuilt -t rookguard:dev .
FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/rookguard ./cmd/rookguard

FROM gcr.io/distroless/static-debian12:nonroot AS prebuilt
COPY bin/rookguard /rookguard
USER 65532:65532
ENTRYPOINT ["/rookguard"]

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/rookguard /rookguard
USER 65532:65532
ENTRYPOINT ["/rookguard"]
