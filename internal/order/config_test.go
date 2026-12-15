package order

import (
	"bytes"
	"encoding/base64"
	"strings"
	"testing"
	"time"
)

// TestLoadConfig_Defaults проверяет значения по умолчанию при незаданных env-переменных.
func TestLoadConfig_Defaults(t *testing.T) {
	for _, k := range []string{
		"ORDER_HTTP_ADDR",
		"DATABASE_URL",
		"JWT_SECRET",
		"JWT_EXPERATION",
		"AES_KEY_B64",
		"INVENTORY_GRPC_ADDR",
		"INVENTORY_GRPC_TIMEOUT",
	} {
		t.Setenv(k, "")
	}

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig failed with defaults: %v", err)
	}

	if cfg.HTTPAddr != ":8080" {
		t.Errorf("HTTPAddr = %q, want %q", cfg.HTTPAddr, ":8080")
	}
	if !strings.Contains(cfg.DatabaseURL, "order_tracker") {
		t.Errorf("unexpected default DatabaseURL = %q", cfg.DatabaseURL)
	}
	if len(cfg.JWTSecret) < 16 {
		t.Errorf("expected JWTSecret len >= 16, got %d", len(cfg.JWTSecret))
	}
	if cfg.JWTExperation != 24*time.Hour {
		t.Errorf("JWTExperation = %v, want %v", cfg.JWTExperation, 24*time.Hour)
	}
	if len(cfg.AESKey) != 32 {
		t.Errorf("AESKey len = %d, want 32", len(cfg.AESKey))
	}
	if cfg.InventoryGRPCAddr != "localhost:9090" {
		t.Errorf("InventoryGRPCAddr = %q, want %q", cfg.InventoryGRPCAddr, "localhost:9090")
	}
	if cfg.GRPCTimeout != 2*time.Second {
		t.Errorf("GRPCTimeout = %v, want %v", cfg.GRPCTimeout, 2*time.Second)
	}
}

// TestLoadConfig_CustomAndInvalidValues проверяет кастомные переменные окружения,
// число секунд в getDurationEnv, валидный AES_KEY_B64 и кейсы ошибок.
func TestLoadConfig_CustomAndInvalidValues(t *testing.T) {
	validKey := bytes.Repeat([]byte("a"), 32)
	validKeyB64 := base64.StdEncoding.EncodeToString(validKey)
	shortKeyB64 := base64.StdEncoding.EncodeToString([]byte("too-short"))

	t.Run("valid custom env and seconds duration", func(t *testing.T) {
		t.Setenv("ORDER_HTTP_ADDR", ":9091")
		t.Setenv("DATABASE_URL", "postgres://user:pass@db:5432/app")
		t.Setenv("JWT_SECRET", "super-secret-jwt-key-123456")
		t.Setenv("JWT_EXPERATION", "3600")
		t.Setenv("AES_KEY_B64", validKeyB64)
		t.Setenv("INVENTORY_GRPC_ADDR", "inventory:9090")
		t.Setenv("INVENTORY_GRPC_TIMEOUT", "5")

		cfg, err := LoadConfig()
		if err != nil {
			t.Fatalf("LoadConfig failed: %v", err)
		}

		if cfg.HTTPAddr != ":9091" {
			t.Errorf("HTTPAddr = %q, want %q", cfg.HTTPAddr, ":9091")
		}
		if cfg.DatabaseURL != "postgres://user:pass@db:5432/app" {
			t.Errorf("DatabaseURL = %q", cfg.DatabaseURL)
		}
		if string(cfg.JWTSecret) != "super-secret-jwt-key-123456" {
			t.Errorf("JWTSecret = %q", string(cfg.JWTSecret))
		}
		if cfg.JWTExperation != 3600*time.Second {
			t.Errorf("JWTExperation = %v, want %v", cfg.JWTExperation, 3600*time.Second)
		}
		if !bytes.Equal(cfg.AESKey, validKey) {
			t.Errorf("AESKey does not match expected 32-byte key")
		}
		if cfg.InventoryGRPCAddr != "inventory:9090" {
			t.Errorf("InventoryGRPCAddr = %q", cfg.InventoryGRPCAddr)
		}
		if cfg.GRPCTimeout != 5*time.Second {
			t.Errorf("GRPCTimeout = %v, want %v", cfg.GRPCTimeout, 5*time.Second)
		}
	})

	t.Run("invalid duration falls back to default", func(t *testing.T) {
		t.Setenv("JWT_EXPERATION", "-10")
		t.Setenv("INVENTORY_GRPC_TIMEOUT", "invalid-duration")

		cfg, err := LoadConfig()
		if err != nil {
			t.Fatalf("LoadConfig failed: %v", err)
		}
		if cfg.JWTExperation != 24*time.Hour {
			t.Errorf("JWTExperation = %v, want fallback %v", cfg.JWTExperation, 24*time.Hour)
		}
		if cfg.GRPCTimeout != 2*time.Second {
			t.Errorf("GRPCTimeout = %v, want fallback %v", cfg.GRPCTimeout, 2*time.Second)
		}
	})

	t.Run("short JWT_SECRET returns error", func(t *testing.T) {
		t.Setenv("JWT_SECRET", "short")

		_, err := LoadConfig()
		if err == nil {
			t.Fatal("expected error for short JWT_SECRET, got nil")
		}
		if !strings.Contains(err.Error(), "JWT_SECRET") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("invalid base64 in AES_KEY_B64 returns error", func(t *testing.T) {
		t.Setenv("AES_KEY_B64", "%%%not-base64%%%")

		_, err := LoadConfig()
		if err == nil {
			t.Fatal("expected error for invalid base64, got nil")
		}
		if !strings.Contains(err.Error(), "decode AES_KEY_B64") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("wrong decoded length in AES_KEY_B64 returns error", func(t *testing.T) {
		t.Setenv("AES_KEY_B64", shortKeyB64)

		_, err := LoadConfig()
		if err == nil {
			t.Fatal("expected error for wrong AES key length, got nil")
		}
		if !strings.Contains(err.Error(), "incorrect AES key length") {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}
