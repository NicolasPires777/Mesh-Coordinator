FROM golang:1.23-alpine AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY main.go ./
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/coordinator .

FROM alpine:3.20

RUN adduser -D -H -u 10001 app \
    && mkdir -p /app/data \
    && chown -R app:app /app

WORKDIR /app
COPY --from=build /out/coordinator /app/coordinator
COPY web /app/web

USER app
ENV ADDR=":8080" \
    TZ="America/Sao_Paulo"

EXPOSE 8080
VOLUME ["/app/data"]
HEALTHCHECK --interval=30s --timeout=3s CMD wget -qO- http://127.0.0.1:8080/api/contents >/dev/null || exit 1

CMD ["/app/coordinator"]
