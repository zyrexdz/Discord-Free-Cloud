package uploader

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"discord-free-cloud/internal/crypto"
	"discord-free-cloud/internal/db"
	"discord-free-cloud/internal/discord"
)

func testUploaderDB(t *testing.T) *db.Database {
	t.Helper()
	database, err := db.InitDB(t.TempDir() + "/drive.db")
	if err != nil {
		t.Fatalf("init db: %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })
	return database
}

func TestCancelledUploadIsNotMarkedCompleted(t *testing.T) {
	database := testUploaderDB(t)
	engine := NewEngine(database, discord.NewClient(""), nil, 1024, 2)

	dir := t.TempDir()
	path := filepath.Join(dir, "payload.bin")
	if err := os.WriteFile(path, make([]byte, 4096), 0644); err != nil {
		t.Fatalf("write: %v", err)
	}

	key, err := crypto.NewDataKey()
	if err != nil {
		t.Fatalf("key: %v", err)
	}

	job := &db.JobRecord{
		ID:          "job-cancel",
		Type:        "UPLOAD",
		FileID:      "file-1",
		FilePath:    path,
		TotalBytes:  4096,
		TotalChunks: 4,
		Status:      db.JobStatusActive,
	}
	if err := database.CreateJob(job); err != nil {
		t.Fatalf("job: %v", err)
	}
	if err := database.UpsertFile(&db.FileRecord{ID: "file-1", Name: "payload.bin", Path: "/payload.bin", Size: 4096}); err != nil {
		t.Fatalf("file: %v", err)
	}

	var items []partWorkItem
	for i := 0; i < 4; i++ {
		ch := db.ChunkRecord{
			ID:         "chunk-" + string(rune('a'+i)),
			JobID:      job.ID,
			FileID:     "file-1",
			ChunkIndex: i,
			ByteOffset: int64(i * 1024),
			ChunkSize:  1024,
			Status:     db.StatusPending,
		}
		if err := database.CreateChunk(&ch); err != nil {
			t.Fatalf("chunk: %v", err)
		}
		items = append(items, partWorkItem{chunk: ch, webhook: "http://127.0.0.1:1/dead", chName: "dead"})
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	tracker := &activeUpload{jobID: job.ID, fileID: job.FileID, cancel: cancel, startTime: time.Now(), lastTime: time.Now()}
	engine.runUpload(ctx, tracker, job, &db.FileRecord{ID: "file-1", Name: "payload.bin", Path: "/payload.bin", Size: 4096}, path, items, key)

	stored, err := database.GetJob(job.ID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if stored.Status == db.JobStatusCompleted {
		t.Fatalf("cancelled upload was marked COMPLETED")
	}
}

func TestUploadKeepsOriginalFileNameFromVirtualPath(t *testing.T) {
	database := testUploaderDB(t)
	engine := NewEngine(database, discord.NewClient(""), nil, 1024, 1)

	dir := t.TempDir()
	tempPath := filepath.Join(dir, "upload-123456")
	if err := os.WriteFile(tempPath, []byte("hello"), 0644); err != nil {
		t.Fatalf("write: %v", err)
	}

	key, _ := crypto.NewDataKey()
	engine.SetMasterKey(key)

	if err := database.AddChannelWithGuild("chan-1", "storage-01", "https://example.invalid/webhooks/1/t", "guild-1", "tok", false); err != nil {
		t.Fatalf("channel: %v", err)
	}
	if err := database.UpsertBotNode(&db.BotNodeRecord{ID: "guild-1", GuildID: "guild-1", BotToken: "tok", GuildName: "Server", Status: "Active"}); err != nil {
		t.Fatalf("node: %v", err)
	}

	_, _ = engine.UploadFile(context.Background(), tempPath, "/My Photo.png", "", "guild-1")

	f, err := database.GetFileByPath("/My Photo.png")
	if err != nil || f == nil {
		t.Fatalf("file row missing: %v", err)
	}
	if f.Name != "My Photo.png" {
		t.Fatalf("stored name is %q, want the original file name", f.Name)
	}
}

func TestFindChunkByHashIsScopedToGuild(t *testing.T) {
	database := testUploaderDB(t)
	job := &db.JobRecord{ID: "job-1", Type: "UPLOAD", FileID: "file-1", FilePath: "/x", Status: db.JobStatusCompleted}
	if err := database.CreateJob(job); err != nil {
		t.Fatalf("job: %v", err)
	}
	chunk := db.ChunkRecord{
		ID:            "chunk-1",
		JobID:         job.ID,
		FileID:        "file-1",
		ChunkIndex:    0,
		ByteOffset:    0,
		ChunkSize:     10,
		SHA256:        "abc123",
		GuildID:       "guild-a",
		ChannelID:     "chan-1",
		MessageID:     "msg-1",
		AttachmentURL: "https://cdn.discordapp.com/attachments/1/2/x.png",
		Status:        db.StatusCompleted,
	}
	if err := database.CreateChunk(&chunk); err != nil {
		t.Fatalf("chunk: %v", err)
	}

	found, err := database.FindChunkByHashInGuild("abc123", "guild-a")
	if err != nil || found == nil {
		t.Fatalf("expected to reuse a part inside guild-a: %v", err)
	}

	other, err := database.FindChunkByHashInGuild("abc123", "guild-b")
	if err == nil && other != nil {
		t.Fatalf("reused a part from guild-a while uploading to guild-b")
	}
}
