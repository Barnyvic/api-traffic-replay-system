# Choose the program with --build-arg CMD=cmd/collector (or cmd/api, examples/source-api, ...)
FROM golang:1.23 AS build
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .
ARG CMD=cmd/collector
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/app ./${CMD}

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/app /app
USER nonroot:nonroot
ENTRYPOINT ["/app"]
