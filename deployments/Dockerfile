# --- СТАДИЯ 1: СБОРКА (BUILDER) ---
ARG GO_VERSION=1.26.8

# Образ с компилятором Go на базе Alpine Linux для сборки бинарника.
FROM golang:${GO_VERSION}-alpine AS builder

WORKDIR /app

# Корневые сертификаты и данные часовых поясов.
RUN apk add --no-cache ca-certificates tzdata

# Сначала копируем go.mod и go.sum, чтобы кэшировать загрузку зависимостей.
COPY go.mod go.sum ./
RUN go mod download

# Копируем весь исходный код репозитория.
COPY . .

# Имя сервиса из папки cmd/ (по умолчанию order-service).
ARG SERVICE_NAME=order-service

# Собираем статический Linux-бинарник и убираем лишние символы/отладочную инфо.
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/service ./cmd/${SERVICE_NAME}


# --- СТАДИЯ 2: ФИНАЛЬНЫЙ ЛЁГКИЙ ОБРАЗ (RUNTIME) ---
# Минималистичный образ без компилятора Go и исходников.
FROM alpine:3.20

WORKDIR /app

# Сертификаты, часовые пояса и непривилегированный пользователь appuser.
RUN apk add --no-cache ca-certificates tzdata && adduser -D -u 10001 appuser

# Копируем только готовый бинарник из стадии builder.
COPY --from=builder /out/service /app/service

USER appuser

ENTRYPOINT ["/app/service"]
