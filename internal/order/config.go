package order

import (
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"
)

type Config struct {
	HTTPAddr          string        // Адрес и порт HTTP-сервера
	DatabaseURL       string        // Строка подключения к PostgreSQL
	JWTSecret         []byte        // Секретный ключ для подписи и проверки JWT
	JWTExperation     time.Duration // Время жизни JWT-токена
	AESKey            []byte        // Симметричный ключ
	InventoryGRPCAddr string        // Адрес gRPC-сервера inventory-service
	GRPCTimeout       time.Duration // Таймаут на один gRPC-вызов к складу
}

// LoadConfig читает настройки из переменных окружения и валидирует критичные поля
func LoadConfig() (Config, error) {
	httpAddr := getEnv("ORDER_HTTP_ADDR", ":8080")

	dbURL := getEnv(
		"DATABASE_URL",
		"postgres://order_user:order_password@localhost:5432/order_tracker?sslmode=disable",
	)

	jwtSecretStr := getEnv("JWT_SECRET", "dev-secret-change-me-in-prod-2026")
	if len(jwtSecretStr) < 16 {
		return Config{}, errors.New("JWT_SECRET must be at least 16 characters long")
	}

	jwtExp := getDurationEnv("JWT_EXPERATION", 24*time.Hour)

	aesKey, err := loadAESKey()
	if err != nil {
		return Config{}, err
	}

	inventoryAddr := getEnv("INVENTORY_GRPC_ADDR", "localhost:9090")

	grpcTimeout := getDurationEnv("INVENTORY_GRPC_TIMEOUT", 2*time.Second)

	return Config{
		HTTPAddr:          httpAddr,
		DatabaseURL:       dbURL,
		JWTSecret:         []byte(jwtSecretStr),
		JWTExperation:     jwtExp,
		AESKey:            aesKey,
		InventoryGRPCAddr: inventoryAddr,
		GRPCTimeout:       grpcTimeout,
	}, nil
}

// loadAESKey загружает 32-байтный ключ для AES-256-GCM из base64 или использует dev-ключ
func loadAESKey() ([]byte, error) {
	rawB64 := os.Getenv("AES_KEY_B64")
	if rawB64 == "" {
		return []byte("0123456789abcdef0123456789abcdef"), nil
	}

	key, err := base64.StdEncoding.DecodeString(rawB64)
	if err != nil {
		return nil, fmt.Errorf("failed to decode AES_KEY_B64 from base64: %w", err)
	}

	if len(key) != 32 {
		return nil, fmt.Errorf("incorrect AES key length: received %d bytes, 32 bytes required for AES-256-GCM", len(key))
	}

	return key, nil
}

// getEnv возвращает значение переменной окружения или fallback, если переменная пустая
func getEnv(key, fallback string) string {
	if val, ok := os.LookupEnv(key); ok && val != "" {
		return val
	}
	return fallback
}

// getDurationEnv читает длительность (например "5s", "24h") или число секунд
func getDurationEnv(key string, fallback time.Duration) time.Duration {
	raw, ok := os.LookupEnv(key)
	if !ok || raw == "" {
		return fallback
	}

	if d, err := time.ParseDuration(raw); err != nil {
		return d
	}

	if secs, err := strconv.Atoi(raw); err == nil && secs > 0 {
		return time.Duration(secs) * time.Second
	}

	return fallback
}
