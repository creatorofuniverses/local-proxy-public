# syntax=docker/dockerfile:1

# Module requires Go 1.25 (github.com/jackc/pgx/v5 declares go 1.25 in its
# own go.mod as a toolchain minimum); building on 1.24 fails with a toolchain
# mismatch. Do not "downgrade" this even though older references may show 1.24.
FROM golang:1.25 AS build
WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

# CGO disabled + static build so the binary runs unmodified on
# distroless/static (no libc, no dynamic linker).
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/proxy ./cmd/proxy

# distroless/static has no shell, no curl, no wget — only the binary itself
# and its runtime deps (ca-certificates, tzdata via the base image). That is
# exactly why the compose healthcheck below must be a subcommand of /proxy
# rather than a shell probe.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/proxy /proxy
USER nonroot:nonroot
EXPOSE 8080
ENTRYPOINT ["/proxy"]
CMD ["serve", "--config", "/etc/proxy/config.yaml"]
