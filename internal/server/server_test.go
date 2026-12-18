package server

import (
	"bytes"
	"encoding/hex"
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
