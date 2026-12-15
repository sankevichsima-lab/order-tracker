package order

import (
	"bytes"
	"errors"
	"testing"
)

// TestEncryptAndDecryptAESGCM проверяет полный цикл шифрования/расшифрования AES-256-GCM,
// уникальность nonce при каждом шифровании и обработку ошибок ключа, длины и целостности.
func TestEncryptAndDecryptAESGCM(t *testing.T) {
	key := bytes.Repeat([]byte("k"), 32)
	otherKey := bytes.Repeat([]byte("x"), 32)
	shortKey := []byte("short-key-16-byt")
	plaintext := []byte("ул. Ленина, д. 10, кв. 25")

	t.Run("encrypt and decrypt roundtrip", func(t *testing.T) {
		enc1, err := EncryptAESGCM(key, plaintext)
		if err != nil {
			t.Fatalf("EncryptAESGCM failed: %v", err)
		}
		if len(enc1) <= len(plaintext) {
			t.Fatalf("expected ciphertext with nonce and tag to be longer than plaintext, got %d", len(enc1))
		}
		if bytes.Contains(enc1, plaintext) {
			t.Fatal("encrypted payload must not contain plaintext")
		}

		enc2, err := EncryptAESGCM(key, plaintext)
		if err != nil {
			t.Fatalf("second EncryptAESGCM failed: %v", err)
		}
		if bytes.Equal(enc1, enc2) {
			t.Fatal("expected distinct ciphertexts due to random nonce")
		}

		decrypted, err := DecryptAESGCM(key, enc1)
		if err != nil {
			t.Fatalf("DecryptAESGCM failed: %v", err)
		}
		if !bytes.Equal(decrypted, plaintext) {
			t.Fatalf("got decrypted %q, want %q", string(decrypted), string(plaintext))
		}
	})

	t.Run("invalid key length", func(t *testing.T) {
		if _, err := EncryptAESGCM(shortKey, plaintext); !errors.Is(err, ErrInvalidAESKey) {
			t.Fatalf("EncryptAESGCM: expected ErrInvalidAESKey, got %v", err)
		}
		if _, err := DecryptAESGCM(shortKey, plaintext); !errors.Is(err, ErrInvalidAESKey) {
			t.Fatalf("DecryptAESGCM: expected ErrInvalidAESKey, got %v", err)
		}
	})

	t.Run("ciphertext too short", func(t *testing.T) {
		_, err := DecryptAESGCM(key, []byte("too-short"))
		if !errors.Is(err, ErrCiphertextTooShort) {
			t.Fatalf("expected ErrCiphertextTooShort, got %v", err)
		}
	})

	t.Run("tampered payload or wrong key fails authentication", func(t *testing.T) {
		sealed, err := EncryptAESGCM(key, plaintext)
		if err != nil {
			t.Fatalf("EncryptAESGCM failed: %v", err)
		}

		tampered := append([]byte(nil), sealed...)
		tampered[len(tampered)-1] ^= 0xff

		if _, err := DecryptAESGCM(key, tampered); !errors.Is(err, ErrDecryptFailed) {
			t.Fatalf("tampered payload: expected ErrDecryptFailed, got %v", err)
		}

		if _, err := DecryptAESGCM(otherKey, sealed); !errors.Is(err, ErrDecryptFailed) {
			t.Fatalf("wrong key: expected ErrDecryptFailed, got %v", err)
		}
	})
}
