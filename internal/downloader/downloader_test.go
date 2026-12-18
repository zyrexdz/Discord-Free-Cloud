package downloader

import (
	"bytes"
	"testing"

	"discord-free-cloud/internal/crypto"
	"discord-free-cloud/internal/db"
)

func testDB(t *testing.T) *db.Database {
	t.Helper()
	database, err := db.InitDB(t.TempDir() + "/drive.db")
	if err != nil {
		t.Fatalf("init db: %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })
	return database
}

func TestDecryptChunkPayloadUsesStoredPlaintextHash(t *testing.T) {
	key := bytes.Repeat([]byte{7}, crypto.KeyLength)
	plain := []byte("the actual file part bytes")
	hash := crypto.ComputeSHA256(plain)

	sealed, err := crypto.EncryptChunk(plain, key, crypto.ChunkAAD(hash))
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}

	chunk := db.ChunkRecord{SHA256: hash, ChunkSize: len(plain)}
	got, err := decryptChunkPayload(sealed, key, chunk)
	if err != nil {
		t.Fatalf("decrypt: %v", err)
	}
	if !bytes.Equal(got, plain) {
		t.Fatalf("decrypted bytes differ")
	}

	chunk.SHA256 = crypto.ComputeSHA256([]byte("different plaintext"))
	if _, err := decryptChunkPayload(sealed, key, chunk); err == nil {
		t.Fatalf("accepted a part whose plaintext hash does not match")
	}
}

func TestOrderedChunksRejectsHole(t *testing.T) {
	database := testDB(t)
	fileID := "file-1"
	if err := database.UpsertFile(&db.FileRecord{ID: fileID, Name: "big.bin", Path: "/big.bin", Size: 100}); err != nil {
		t.Fatalf("file: %v", err)
	}
	if err := database.CreateJob(&db.JobRecord{ID: "job-1", Type: "UPLOAD", FileID: fileID, FilePath: "/big.bin", Status: db.JobStatusActive}); err != nil {
		t.Fatalf("job: %v", err)
	}
	chunks := []db.ChunkRecord{
		{ID: "c0", JobID: "job-1", FileID: fileID, ChunkIndex: 0, ByteOffset: 0, ChunkSize: 50, Status: db.StatusCompleted},
		{ID: "c2", JobID: "job-1", FileID: fileID, ChunkIndex: 2, ByteOffset: 100, ChunkSize: 50, Status: db.StatusCompleted},
	}
	for _, ch := range chunks {
		if err := database.CreateChunk(&ch); err != nil {
			t.Fatalf("chunk: %v", err)
		}
	}

	e := &Engine{db: database}
	if _, err := e.orderedChunksForFile(fileID); err == nil {
		t.Fatalf("hole in the part index was accepted")
	}
}

func TestOrderedChunksDedupesMultiServerRows(t *testing.T) {
	database := testDB(t)
	fileID := "file-dup"
	if err := database.UpsertFile(&db.FileRecord{ID: fileID, Name: "big.bin", Path: "/big.bin", Size: 100}); err != nil {
		t.Fatalf("file: %v", err)
	}
	if err := database.CreateJob(&db.JobRecord{ID: "job-dup", Type: "UPLOAD", FileID: fileID, FilePath: "/big.bin", Status: db.JobStatusActive}); err != nil {
		t.Fatalf("job: %v", err)
	}
	rows := []db.ChunkRecord{
		{ID: "a0", JobID: "job-dup", FileID: fileID, ChunkIndex: 0, ByteOffset: 0, ChunkSize: 50, GuildID: "g1", Status: db.StatusCompleted},
		{ID: "b0", JobID: "job-dup", FileID: fileID, ChunkIndex: 0, ByteOffset: 0, ChunkSize: 50, GuildID: "g2", Status: db.StatusCompleted},
		{ID: "a1", JobID: "job-dup", FileID: fileID, ChunkIndex: 1, ByteOffset: 50, ChunkSize: 50, GuildID: "g1", Status: db.StatusCompleted},
		{ID: "b1", JobID: "job-dup", FileID: fileID, ChunkIndex: 1, ByteOffset: 50, ChunkSize: 50, GuildID: "g2", Status: db.StatusCompleted},
	}
	for _, ch := range rows {
		if err := database.CreateChunk(&ch); err != nil {
			t.Fatalf("chunk: %v", err)
		}
	}

	e := &Engine{db: database}
	ordered, err := e.orderedChunksForFile(fileID)
	if err != nil {
		t.Fatalf("ordered: %v", err)
	}
	if len(ordered) != 2 {
		t.Fatalf("got %d parts, want 2", len(ordered))
	}
	if ordered[0].ChunkIndex != 0 || ordered[1].ChunkIndex != 1 {
		t.Fatalf("wrong order: %d, %d", ordered[0].ChunkIndex, ordered[1].ChunkIndex)
	}
}

func TestDecryptLegacyFileIDChunkIndexAAD(t *testing.T) {
	key := bytes.Repeat([]byte{9}, crypto.KeyLength)
	plain := []byte("old part encrypted before the content addressed format")
	hash := crypto.ComputeSHA256(plain)

	legacyAAD := []byte("file-legacy:0")
	sealed, err := crypto.EncryptChunk(plain, key, legacyAAD)
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}

	chunk := db.ChunkRecord{FileID: "file-legacy", ChunkIndex: 0, ChunkSize: len(plain), SHA256: hash}
	got, err := decryptChunkPayload(sealed, key, chunk)
	if err != nil {
		t.Fatalf("legacy decrypt failed: %v", err)
	}
	if !bytes.Equal(got, plain) {
		t.Fatalf("legacy bytes differ")
	}
}
