package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"discord-free-cloud/internal/crypto"
	"discord-free-cloud/internal/db"
	"discord-free-cloud/internal/discord"
)

type Snapshot struct {
	Version         string             `json:"version"`
	CreatedAt       int64              `json:"created_at"`
	Files           []db.FileRecord    `json:"files"`
	Chunks          []db.ChunkRecord   `json:"chunks"`
	StorageChannels []db.ChannelRecord `json:"storage_channels"`
}

type Manager struct {
	db        *db.Database
	discord   *discord.Client
	masterKey []byte
}

func New(database *db.Database, discordClient *discord.Client, masterKey []byte) *Manager {
	return &Manager{
		db:        database,
		discord:   discordClient,
		masterKey: masterKey,
	}
}

func (s *Manager) SetMasterKey(key []byte) {
	s.masterKey = key
}

func (s *Manager) Sync(ctx context.Context) (string, error) {
	if len(s.masterKey) != crypto.KeyLength {
		return "", errors.New("please enter your master password in Easy Setup first")
	}

	metaChannel, err := s.db.GetMetadataChannel()
	if err != nil || metaChannel == nil {
		guildID, _ := s.db.GetSetting("guild_id")
		if guildID != "" {
			res, err := s.discord.SetupServer(ctx, guildID)
			if err == nil && res.MetadataChannel.ID != "" {
				_ = s.db.AddChannel(res.MetadataChannel.ID, res.MetadataChannel.Name, "", true)
				metaChannel = &db.ChannelRecord{
					ChannelID:   res.MetadataChannel.ID,
					ChannelName: res.MetadataChannel.Name,
					IsMetadata:  true,
				}
			}
		}
	}

	if metaChannel == nil {
		return "", errors.New("backup channel is not ready please enter your server ID in Easy Setup first")
	}

	files, err := s.db.GetAllFiles()
	if err != nil {
		return "", fmt.Errorf("could not get files %w", err)
	}

	var allChunks []db.ChunkRecord
	for _, f := range files {
		chunks, err := s.db.GetChunksForFile(f.ID)
		if err == nil {
			allChunks = append(allChunks, chunks...)
		}
	}

	channels, err := s.db.GetStorageChannels()
	if err != nil {
		return "", fmt.Errorf("could not get channels %w", err)
	}

	manifest := Snapshot{
		Version:         "1.0",
		CreatedAt:       time.Now().Unix(),
		Files:           files,
		Chunks:          allChunks,
		StorageChannels: channels,
	}

	manifestJSON, err := json.Marshal(manifest)
	if err != nil {
		return "", fmt.Errorf("could not encode manifest %w", err)
	}

	aad := []byte("discord-free-cloud-backup-v1")
	encryptedManifest, err := crypto.EncryptChunk(manifestJSON, s.masterKey, aad)
	if err != nil {
		return "", fmt.Errorf("could not lock backup snapshot %w", err)
	}

	pngWrapped := crypto.WrapPNG(encryptedManifest)
	timestampStr := time.Now().Format("2006 01 02 15 04 05")
	filename := fmt.Sprintf("backup_checkpoint_%s.png", timestampStr)
	metaMsg := fmt.Sprintf("Backup Image Snapshot with %d files", len(files))

	res, err := s.discord.UploadChunk(ctx, metaChannel.ChannelID, metaChannel.WebhookURL, filename, pngWrapped, metaMsg)
	if err != nil {
		return "", fmt.Errorf("could not upload backup to discord %w", err)
	}

	_ = s.db.SetSetting("last_catalog_sync", fmt.Sprintf("%d", time.Now().Unix()))
	return res.MessageID, nil
}

func (s *Manager) Restore(ctx context.Context, metaChannelID string) (*Snapshot, error) {
	if len(s.masterKey) != crypto.KeyLength {
		return nil, errors.New("please enter your master password in Easy Setup first")
	}
	if metaChannelID == "" {
		metaChannel, err := s.db.GetMetadataChannel()
		if err == nil && metaChannel != nil {
			metaChannelID = metaChannel.ChannelID
		} else {
			guildID, _ := s.db.GetSetting("guild_id")
			if guildID != "" {
				res, err := s.discord.SetupServer(ctx, guildID)
				if err == nil && res.MetadataChannel.ID != "" {
					_ = s.db.AddChannel(res.MetadataChannel.ID, res.MetadataChannel.Name, "", true)
					metaChannelID = res.MetadataChannel.ID
				}
			}
		}
	}
	if metaChannelID == "" {
		return nil, errors.New("backup channel ID needed for restore")
	}

	freshURL, err := s.discord.AttachmentURL(ctx, metaChannelID, "", "")
	if err != nil {
		return nil, fmt.Errorf("could not find backup in discord channel %w", err)
	}

	encBytes, err := s.discord.DownloadChunk(ctx, freshURL)
	if err != nil {
		return nil, fmt.Errorf("could not download backup file %w", err)
	}

	unwrapped := crypto.UnwrapPNG(encBytes)
	decryptedJSON, err := crypto.DecryptChunk(unwrapped, s.masterKey, []byte("discord-free-cloud-backup-v1"))
	if err != nil {
		decryptedJSON, err = crypto.DecryptChunk(unwrapped, s.masterKey, []byte("discord drive backup checkpoint v1"))
	}
	if err != nil {
		return nil, fmt.Errorf("could not open backup check your password %w", err)
	}

	var manifest Snapshot
	if err := json.Unmarshal(decryptedJSON, &manifest); err != nil {
		return nil, fmt.Errorf("invalid backup format %w", err)
	}

	for _, f := range manifest.Files {
		_ = s.db.UpsertFile(&f)
	}

	jobsSeen := make(map[string]bool)
	for _, ch := range manifest.Chunks {
		if ch.JobID != "" && !jobsSeen[ch.JobID] {
			jobsSeen[ch.JobID] = true
			if _, err := s.db.GetJob(ch.JobID); err != nil {
				_ = s.db.CreateJob(&db.JobRecord{
					ID:              ch.JobID,
					Type:            "UPLOAD",
					FileID:          ch.FileID,
					FilePath:        "",
					TotalBytes:      0,
					TotalChunks:     0,
					CompletedChunks: 0,
					Status:          db.JobStatusCompleted,
					CreatedAt:       time.Now().Unix(),
				})
			}
		}
		_ = s.db.CreateChunkIfMissing(&ch)
	}
	for _, ch := range manifest.StorageChannels {
		_ = s.db.AddChannelWithGuild(ch.ChannelID, ch.ChannelName, ch.WebhookURL, ch.GuildID, ch.BotToken, ch.IsMetadata)
	}

	return &manifest, nil
}
