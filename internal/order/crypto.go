package order

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
)

var (
	// ErrInvalidAESKey возвращается, если длина ключа не подходит для AES (ожидаем 32 байта для AES-256)
	ErrInvalidAESKey = errors.New("invalid AES key length: expected 32 bytes")
	// ErrCiphertextTooShort возвращается, если в БД/буфере данных меньше байт, чем минимальный nonce
	ErrCiphertextTooShort = errors.New("ciphertext is too short")
	// ErrDecryptFailed возвращается при неверном ключе, подмене данных или повреждённом теге GCM
	ErrDecryptFailed = errors.New("failed to decrypt payload")
)

// EncryptAESGCM шифрует plaintext с помощью AES-256-GCM и возвращает [nonce + ciphertext + tag]
func EncryptAESGCM(key, plaintext []byte) ([]byte, error) {
	if len(key) != 32 {
		return nil, ErrInvalidAESKey
	}

	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("create aes cipher: %w", err)
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("create gcm: %w", err)
	}

	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("generate nonce: %w", err)
	}

	sealed := gcm.Seal(nonce, nonce, plaintext, nil)

	return sealed, nil
}

// DecryptAESGCM расшифровывает данные формата [nonce + ciphertext + tag] и проверяет целостность
func DecryptAESGCM(key, payload []byte) ([]byte, error) {
	if len(key) != 32 {
		return nil, ErrInvalidAESKey
	}

	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("create aes cipher: %w", err)
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("create gcm: %w", err)
	}

	nonceSize := gcm.NonceSize()
	if len(payload) < nonceSize {
		return nil, ErrCiphertextTooShort
	}

	nonce := payload[:nonceSize]
	ciphertext := payload[nonceSize:]

	plaintext, err := gcm.Open(nil, nonce, ciphertext, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrDecryptFailed, err)
	}

	return plaintext, nil
}
