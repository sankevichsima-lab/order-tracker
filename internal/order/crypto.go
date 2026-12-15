package order

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
)

// Errors returned by AES-256-GCM encryption and decryption operations.
// Ошибки, возвращаемые операциями шифрования и расшифрования AES-256-GCM.
var (
	ErrInvalidAESKey      = errors.New("invalid AES key length: expected 32 bytes")
	ErrCiphertextTooShort = errors.New("ciphertext is too short")
	ErrDecryptFailed      = errors.New("failed to decrypt payload")
)

// EncryptAESGCM encrypts plaintext with AES-256-GCM and prepends a random nonce.
// EncryptAESGCM шифрует plaintext с помощью AES-256-GCM и добавляет случайный nonce в начало.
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

	// Generate a fresh random nonce per message so identical plaintexts produce distinct ciphertexts.
	// Генерируем новый случайный nonce для каждого сообщения, чтобы одинаковые данные давали разный шифртекст.
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("generate nonce: %w", err)
	}

	// Append ciphertext and GCM authentication tag right after the nonce prefix.
	// Дописываем шифртекст и тег аутентификации GCM сразу после префикса nonce.
	sealed := gcm.Seal(nonce, nonce, plaintext, nil)

	return sealed, nil
}

// DecryptAESGCM decrypts [nonce + ciphertext + tag] payloads and verifies GCM integrity.
// DecryptAESGCM расшифровывает данные формата [nonce + ciphertext + tag] и проверяет целостность GCM.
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
