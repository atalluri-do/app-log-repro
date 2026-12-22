FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod main.go ./
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/app-log-repro .

FROM alpine:3.21
RUN adduser -D -u 10001 appuser
COPY --from=build /out/app-log-repro /usr/local/bin/app-log-repro
USER appuser
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/app-log-repro"]
