package crypto

import (
	"bytes"
	"testing"
)

func TestChunkAADIsContentAddressed(t *testing.T) {
	data := []byte("some file part content")
	hashA := ComputeSHA256(data)

	key := make([]byte, KeyLength)
	for i := range key {
		key[i] = byte(i)
	}

	sealed, err := EncryptChunk(data, key, ChunkAAD(hashA))
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}

	open, err := DecryptChunk(sealed, key, ChunkAAD(hashA))
	if err != nil {
		t.Fatalf("decrypt: %v", err)
	}
	if !bytes.Equal(open, data) {
		t.Fatalf("round trip mismatch")
	}

	other := ComputeSHA256([]byte("different content"))
	if _, err := DecryptChunk(sealed, key, ChunkAAD(other)); err == nil {
		t.Fatalf("decrypt succeeded with a different part hash")
	}
}

func TestDataKeyWrapRoundTrip(t *testing.T) {
	kek := DeriveKey("correct horse battery staple", []byte("0123456789abcdef"))
	dataKey, err := NewDataKey()
	if err != nil {
		t.Fatalf("new key: %v", err)
	}

	wrapped, err := WrapDataKey(dataKey, kek)
	if err != nil {
		t.Fatalf("wrap: %v", err)
	}

	unwrapped, err := UnwrapDataKey(wrapped, kek)
	if err != nil {
		t.Fatalf("unwrap: %v", err)
	}
	if !bytes.Equal(unwrapped, dataKey) {
		t.Fatalf("unwrap returned a different key")
	}

	wrongKek := DeriveKey("wrong password", []byte("0123456789abcdef"))
	if _, err := UnwrapDataKey(wrapped, wrongKek); err == nil {
		t.Fatalf("wrong password unwrapped the data key")
	}
}

func TestWrapDataKeyRejectsShortKey(t *testing.T) {
	kek := DeriveKey("password", []byte("0123456789abcdef"))
	if _, err := WrapDataKey([]byte("short"), kek); err == nil {
		t.Fatalf("short data key was wrapped")
	}
}
