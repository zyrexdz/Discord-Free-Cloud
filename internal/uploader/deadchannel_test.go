package uploader

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"discord-free-cloud/internal/crypto"
	"discord-free-cloud/internal/db"
	"discord-free-cloud/internal/discord"
)

func TestUploadSkipsDeadServerAndKeepsName(t *testing.T) {
	var uploads atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "dead") {
			http.NotFound(w, r)
			return
		}
		if r.Method == http.MethodGet {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"wh-1","channel_id":"chan-live","name":"storage 01 Uploader"}`))
			return
		}
		uploads.Add(1)
		resp := map[string]any{
			"id":         "msg-1",
			"channel_id": "chan-live",
			"attachments": []map[string]any{
				{"id": "att-1", "filename": "image_part_00000.png", "size": 100, "url": "https://cdn.example/att-1", "proxy_url": "https://cdn.example/att-1"},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	database := testUploaderDB(t)
	client := discord.NewClient("")
	engine := NewEngine(database, client, nil, 1024, 2)
	key, err := crypto.NewDataKey()
	if err != nil {
		t.Fatalf("key: %v", err)
	}
	engine.SetMasterKey(key)

	liveURL := srv.URL + "/live/webhook"
	deadURL := srv.URL + "/dead/webhook"

	if err := database.AddChannelWithGuild("chan-live", "storage-01", liveURL, "guild-live", "tok", false); err != nil {
		t.Fatalf("live channel: %v", err)
	}
	if err := database.AddChannelWithGuild("chan-dead", "storage-01", deadURL, "guild-dead", "tok", false); err != nil {
		t.Fatalf("dead channel: %v", err)
	}
	for _, g := range []struct{ id, name string }{{"guild-live", "Live Server"}, {"guild-dead", "Dead Server"}} {
		if err := database.UpsertBotNode(&db.BotNodeRecord{ID: g.id, GuildID: g.id, BotToken: "tok", GuildName: g.name, Status: "Active"}); err != nil {
			t.Fatalf("node: %v", err)
		}
	}

	dir := t.TempDir()
	tempPath := filepath.Join(dir, "upload-999")
	if err := os.WriteFile(tempPath, []byte("abcdefghij"), 0644); err != nil {
		t.Fatalf("write: %v", err)
	}

	jobID, err := engine.UploadFile(context.Background(), tempPath, "/Holiday Photo.jpg", "", "guild-live", "guild-dead")
	if err != nil {
		t.Fatalf("upload start: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		job, jobErr := database.GetJob(jobID)
		if jobErr == nil && job != nil && job.Status == db.JobStatusCompleted {
			break
		}
		if jobErr == nil && job != nil && job.Status == db.JobStatusFailed {
			t.Fatalf("upload failed although one server was alive")
		}
		time.Sleep(10 * time.Millisecond)
	}

	job, _ := database.GetJob(jobID)
	if job == nil {
		t.Fatalf("job missing")
	}

	file, err := database.GetFileByPath("/Holiday Photo.jpg")
	if err != nil || file == nil {
		t.Fatalf("file record missing: %v", err)
	}
	if file.Name != "Holiday Photo.jpg" {
		t.Fatalf("name = %q, want original", file.Name)
	}
}
