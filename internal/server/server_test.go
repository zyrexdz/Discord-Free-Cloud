package server

import (
	"bytes"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"testing"

	"discord-free-cloud/internal/catalog"
	"discord-free-cloud/internal/crypto"
	"discord-free-cloud/internal/db"
	"discord-free-cloud/internal/discord"
	"discord-free-cloud/internal/downloader"
	"discord-free-cloud/internal/uploader"
)

func newTestServer(t *testing.T) *Server {
	t.Helper()
	database, err := db.InitDB(t.TempDir() + "/drive.db")
	if err != nil {
		t.Fatalf("init db: %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })

	client := discord.NewClient("")
	up := uploader.NewEngine(database, client, nil, 8*1024*1024, 2)
	down := downloader.NewEngine(database, client, nil, 2)
	cat := catalog.New(database, client, nil)
	return NewServer(database, client, up, down, cat, nil)
}

func TestPasswordChangeKeepsFilesReadable(t *testing.T) {
	s := newTestServer(t)

	salt, err := crypto.GenerateSalt()
	if err != nil {
		t.Fatalf("salt: %v", err)
	}
	oldKek := crypto.DeriveKey("old password", salt)
	dataKey, err := crypto.NewDataKey()
	if err != nil {
		t.Fatalf("data key: %v", err)
	}
	wrapped, err := crypto.WrapDataKey(dataKey, oldKek)
	if err != nil {
		t.Fatalf("wrap: %v", err)
	}
	if err := s.db.SetSetting("master_salt_hex", hex.EncodeToString(salt)); err != nil {
		t.Fatalf("salt setting: %v", err)
	}
	if err := s.db.SetSetting("master_pass_hash", crypto.ComputeSHA256(oldKek)); err != nil {
		t.Fatalf("hash setting: %v", err)
	}
	if err := s.db.SetSetting("master_wrapped_key", hex.EncodeToString(wrapped)); err != nil {
		t.Fatalf("wrapped setting: %v", err)
	}

	sealed, err := crypto.EncryptChunk([]byte("precious bytes"), dataKey, crypto.ChunkAAD(crypto.ComputeSHA256([]byte("precious bytes"))))
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}

	if ok, err := s.unlockWithPassword("old password"); err != nil || !ok {
		t.Fatalf("unlock with old password failed: %v", err)
	}
	if err := s.changePassword("old password", "a much better password"); err != nil {
		t.Fatalf("change password: %v", err)
	}

	s2 := &Server{db: s.db, uploader: s.uploader, downloader: s.downloader, catalog: s.catalog}
	s2.uploader.SetMasterKey(nil)
	s2.downloader.SetMasterKey(nil)
	s2.catalog.SetMasterKey(nil)

	if ok, err := s2.unlockWithPassword("old password"); err == nil && ok {
		t.Fatalf("old password still unlocks the drive")
	}
	if ok, err := s2.unlockWithPassword("a much better password"); err != nil || !ok {
		t.Fatalf("new password failed: %v", err)
	}

	got, err := crypto.DecryptChunk(sealed, s2.uploader.MasterKeyCopy(), crypto.ChunkAAD(crypto.ComputeSHA256([]byte("precious bytes"))))
	if err != nil {
		t.Fatalf("decrypt after password change: %v", err)
	}
	if !bytes.Equal(got, []byte("precious bytes")) {
		t.Fatalf("data changed after password change")
	}
}

func TestChangePasswordRequiresCurrentPassword(t *testing.T) {
	s := newTestServer(t)
	salt, _ := crypto.GenerateSalt()
	kek := crypto.DeriveKey("original password", salt)
	dataKey, _ := crypto.NewDataKey()
	wrapped, _ := crypto.WrapDataKey(dataKey, kek)
	_ = s.db.SetSetting("master_salt_hex", hex.EncodeToString(salt))
	_ = s.db.SetSetting("master_pass_hash", crypto.ComputeSHA256(kek))
	_ = s.db.SetSetting("master_wrapped_key", hex.EncodeToString(wrapped))
	s.setDataKey(dataKey)

	if err := s.changePassword("", "attacker password"); err == nil {
		t.Fatalf("password changed without the current password")
	}
	if err := s.changePassword("wrong password", "attacker password"); err == nil {
		t.Fatalf("password changed with a wrong current password")
	}
}

func TestSanitizeFileName(t *testing.T) {
	cases := map[string]string{
		"report.pdf":             "report.pdf",
		"dir/sub/photo.png":      "photo.png",
		`C:\Users\me\secret.txt`: "secret.txt",
		"../../etc/passwd":       "passwd",
		"..":                     "",
		".":                      "",
		"":                       "",
		"file:with:colons.txt":   "filewithcolons.txt",
		"  padded name.txt  ":    "padded name.txt",
	}
	for in, want := range cases {
		if got := sanitizeFileName(in); got != want {
			t.Errorf("sanitizeFileName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestAPIRequiresSessionToken(t *testing.T) {
	s := newTestServer(t)
	mux := http.NewServeMux()
	s.RegisterRoutes(mux)

	req := httptest.NewRequest(http.MethodGet, "/api/files", nil)
	req.Host = "127.0.0.1:8080"
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /api/files without a session = %d, want 401", rec.Code)
	}

	token, err := s.issueSession()
	if err != nil {
		t.Fatalf("issue session: %v", err)
	}
	req = httptest.NewRequest(http.MethodGet, "/api/files", nil)
	req.Host = "127.0.0.1:8080"
	req.AddCookie(&http.Cookie{Name: sessionCookieName, Value: token})
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/files with a session = %d, want 200", rec.Code)
	}
}

func TestAPIRejectsCrossSiteOrigin(t *testing.T) {
	s := newTestServer(t)
	token, err := s.issueSession()
	if err != nil {
		t.Fatalf("issue session: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/files", nil)
	req.Host = "127.0.0.1:8080"
	req.Header.Set("Origin", "https://evil.example")
	req.AddCookie(&http.Cookie{Name: sessionCookieName, Value: token})
	rec := httptest.NewRecorder()
	s.withSession(s.handleFiles)(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("cross-site request = %d, want 403", rec.Code)
	}
}

func TestDeleteMissingFileReturns404(t *testing.T) {
	s := newTestServer(t)
	key, _ := crypto.NewDataKey()
	s.setDataKey(key)

	body := bytes.NewBufferString(`{"file_id":"does-not-exist"}`)
	req := httptest.NewRequest(http.MethodPost, "/api/delete", body)
	req.Host = "127.0.0.1:8080"
	rec := httptest.NewRecorder()
	s.handleDelete(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("delete missing file = %d, want 404", rec.Code)
	}
}

func TestCleanChannelsNeedsConfirmAndUnlock(t *testing.T) {
	s := newTestServer(t)
	req := httptest.NewRequest(http.MethodPost, "/api/channels/clean", bytes.NewBufferString(`{}`))
	req.Host = "127.0.0.1:8080"
	rec := httptest.NewRecorder()
	s.handleCleanChannels(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("clean with locked drive = %d, want 401", rec.Code)
	}

	key, _ := crypto.NewDataKey()
	s.setDataKey(key)
	req = httptest.NewRequest(http.MethodPost, "/api/channels/clean", bytes.NewBufferString(`{"all_servers":true}`))
	req.Host = "127.0.0.1:8080"
	rec = httptest.NewRecorder()
	s.handleCleanChannels(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("clean without confirm = %d, want 400", rec.Code)
	}
}
