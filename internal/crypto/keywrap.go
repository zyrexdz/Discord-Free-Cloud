package crypto

import (
	"crypto/rand"
	"errors"
	"fmt"
)

const dataKeyLength = 32

var wrapAAD = []byte("discord-free-cloud:data-key:v1")

func NewDataKey() ([]byte, error) {
	key := make([]byte, dataKeyLength)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("could not create data key %w", err)
	}
	return key, nil
}

func WrapDataKey(dataKey, kek []byte) ([]byte, error) {
	if len(dataKey) != dataKeyLength {
		return nil, errors.New("data key has invalid length")
	}
	return EncryptChunk(dataKey, kek, wrapAAD)
}

func UnwrapDataKey(wrapped, kek []byte) ([]byte, error) {
	dataKey, err := DecryptChunk(wrapped, kek, wrapAAD)
	if err != nil {
		return nil, err
	}
	if len(dataKey) != dataKeyLength {
		return nil, errors.New("wrapped data key has invalid length")
	}
	return dataKey, nil
}
