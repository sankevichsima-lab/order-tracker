package order

import (
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"
)

// Config holds runtime settings for the order service loaded from environment variables.
// Config хранит параметры запуска сервиса заказов, загружаемые из переменных окружения.
type Config struct {
	HTTPAddr          string
	DatabaseURL       string
	JWTSecret         []byte
	JWTExperation     time.Duration
	AESKey            []byte
	InventoryGRPCAddr string
	GRPCTimeout       time.Duration
}

// LoadConfig loads and validates order service configuration from environment variables.
// LoadConfig загружает и валидирует конфигурацию сервиса заказов из переменных окружения.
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

// loadAESKey decodes a 32-byte base64 AES-256-GCM key from AES_KEY_B64 or falls back to a dev key.
// loadAESKey декодирует 32-байтный base64-ключ AES-256-GCM из AES_KEY_B64 или использует dev-ключ.
func loadAESKey() ([]byte, error) {
	rawB64 := os.Getenv("AES_KEY_B64")
	if rawB64 == "" {
		// Use a fixed 32-byte dev fallback only when AES_KEY_B64 is unset.
		// Используем фиксированный 32-байтный dev-ключ только когда AES_KEY_B64 не задан.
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

func getEnv(key, fallback string) string {
	if val, ok := os.LookupEnv(key); ok && val != "" {
		return val
	}
	return fallback
}

// getDurationEnv parses a Go duration string or positive integer seconds from an environment variable.
// getDurationEnv читает длительность в формате Go или положительное число секунд из переменной окружения.
func getDurationEnv(key string, fallback time.Duration) time.Duration {
	raw, ok := os.LookupEnv(key)
	if !ok || raw == "" {
		return fallback
	}

	if d, err := time.ParseDuration(raw); err == nil {
		return d
	}

	if secs, err := strconv.Atoi(raw); err == nil && secs > 0 {
		return time.Duration(secs) * time.Second
	}

	return fallback
}
