# Discord Free Cloud

Use your own Discord servers as private file storage. Files are encrypted on your PC before they leave it, split into small pieces, and kept in channels you control. You get a dashboard on your computer that looks and works like a small cloud drive. No account, no subscription, no server to rent.

[![Go](https://img.shields.io/badge/Go-1.25+-00ADD8?style=flat-square&logo=go&logoColor=white)](https://go.dev)
[![License: MIT](https://img.shields.io/badge/license-MIT-green?style=flat-square)](LICENSE)
[![Platform](https://img.shields.io/badge/platform-Windows%2010%2F11-0078D4?style=flat-square&logo=windows&logoColor=white)](#requirements)

![Discord Free Cloud dashboard](dashboard.png)

---

## What it does

- **Big files are fine.** Files are cut into 7.5 MB parts, so you can upload a 10 GB movie or a 500 GB backup without hitting Discord's upload limit.
- **Encrypted before upload.** Every part is locked with AES-256-GCM on your computer. Discord only sees picture files with scrambled bytes inside.
- **Files stay yours.** The key never leaves your PC. The only thing that can open your files is your password.
- **Multi-server copies.** Send each part to more than one Discord server. If one server goes away, the others still have your data.
- **Watch and listen in the browser.** Video, music, images and PDFs open right in the dashboard, and you can jump around the timeline.
- **One-click reuse.** If a part was uploaded before, it is not uploaded again.
- **Password can change without re-uploading.** A random key does the locking, and your password unlocks that key. Change the password any time; old files still open.

---

## How it compares

|  | Discord Free Cloud | Google Drive | Dropbox |
|---|---|---|---|
| Price | Free, on servers you already have | $9.99/mo for 2 TB | $11.99/mo for 2 TB |
| Size limit | Whatever your servers can hold | Plan quota | Plan quota |
| File size | Any size, split into parts | Plan quota | Plan quota |
| Encryption | Local, key stays on your PC | Provider side | Provider side |
| Video | Plays straight from the parts | Re-encoded | Limited |
| Extra copies | Send parts to several servers | No | No |

Parts live as normal attachments in your own Discord channels. Anyone who can open those channels can see the channel names, how many parts a file has, and how big the uploads are. Discord's rules for bots and file hosting apply like they do for any bot. The app does not hide from Discord; it just splits and encrypts your files before they go out.

---

## Requirements

- Windows 10 or 11
- [Go 1.25 or newer](https://go.dev/dl/) if you build from source, or grab the release exe
- A Discord server where you can add a bot, and a bot token from the [Developer Portal](https://discord.com/developers/applications)

---

## Quick start

```powershell
git clone https://github.com/zyrexdz/Discord-Free-Cloud.git
cd Discord-Free-Cloud
.\start.bat
```

The dashboard opens at `http://127.0.0.1:8080`. `start.bat` builds the exe the first time if Go is installed, then launches it. Next time just double-click the exe.

---

## Setup

### 1. Make a bot

1. Open the [Discord Developer Portal](https://discord.com/developers/applications) and click **New Application**.
2. Go to **Bot**, click **Reset Token**, and copy the token.
3. Turn on **Message Content Intent** under the Bot settings.
4. Go to **OAuth2 > URL Generator**, tick `bot` and `applications.commands`, pick the Administrator permission, and open the link it gives you to add the bot to your server.

### 2. Get your server ID

In Discord, enable **Developer Mode** under Settings > Advanced. Right-click your server icon and pick **Copy Server ID**.

### 3. Connect and upload

1. Open `http://127.0.0.1:8080`.
2. Pick a password. It needs at least 8 characters.
3. Paste your bot token and click **Verify Bot**, then **Invite Bot** if you have not invited it yet.
4. Drag files or folders into the window.

---

## Flags

```powershell
.\discord-free-cloud.exe [flags]
```

| Flag | What it does | Default |
|---|---|---|
| `-port` | Dashboard port | `8080` |
| `-db` | Where the index database lives | `%APPDATA%\DiscordFreeCloud\drive.db` |
| `-password` | Pass the password on the command line | none |
| `-workers` | Parallel upload/download threads | `6` |
| `-chunk-size` | Part size in bytes | `7864320` (7.5 MB) |
| `-no-browser` | Do not open the browser on start | `false` |
| `-no-prompt` | Do not ask for the password in the console | `false` |

---

## Good to know

**What happens when an attachment link expires?**
Discord links expire after 24 hours. The app asks Discord for a fresh link whenever you download or stream, so nothing breaks.

**What if a server gets removed?**
When a channel is gone, the app notices the first time it tries to use it, drops that channel, and moves the part to another live channel. A dead server no longer stops an upload.

**Where is my stuff stored on the PC?**
Only the index database, in `%APPDATA%\DiscordFreeCloud\drive.db`. Your files are not kept on disk. Everything is fetched and decrypted when you open it.

**Can I use more than one Discord server?**
Yes. Add another bot or server under My Bots and the app spreads parts across them. Each part goes to every connected server, so any one of them has a full copy.

**What does "Invalid Token" mean?**
Discord stopped accepting the bot token. Tokens stop working when you reset them in the portal or the bot is deleted. Make a new token and paste it in My Bots; the servers come back online.

**Is there anything that could get my account in trouble?**
You are sending your own data through your own bot, which is how many bots work. Very large amounts of upload traffic can look odd to Discord, so do not run it as a public service for strangers. Keep backups of anything you cannot lose.

---

## Building from source

```powershell
go build -ldflags="-s -w" -o discord-free-cloud.exe ./cmd/app
```

Tests:

```powershell
go test ./...
```

Release builds are made by pushing a `v*` tag. The workflow builds the exe, makes an installer with Inno Setup, writes checksums, and publishes the release.

---

## License

MIT. See [LICENSE](LICENSE).

If this helped you, drop a star so other people find it.