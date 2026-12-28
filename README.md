# Chit Chat

A self-hosted, real-time chat application with servers, channels, password-protected servers and an admin moderation role. It runs as a single Node.js process with an embedded SQLite database and a single-file frontend. There is no build step.

![Chat view](docs/screenshots/chat.png)

## Features

- **Servers and channels.** Each server has its own channels, member list and message history. Servers can be open or protected by a password.
- **Guest access.** Users pick a display name and an optional avatar. There are no accounts. The name and avatar are remembered in the browser.
- **Real-time messaging** over Socket.IO, with typing indicators, an online member list per server, replies with a quoted preview, and an emoji picker.
- **Persistent history.** Messages are stored in SQLite. The last 50 messages of a channel are sent when you open it.
- **Message deletion.** Users can delete their own messages. Admins can delete any message.
- **Admin tools.** Create and edit servers, set or remove server passwords, rename and delete channels, clear a channel or a whole server, and permanently remove individual messages.
- **Responsive UI.** A three-column layout on desktop and an off-canvas sidebar on small screens.

| Server password | Admin login |
| --- | --- |
| ![Locked server prompt](docs/screenshots/locked-server.png) | ![Admin login](docs/screenshots/admin-login.png) |

## Tech stack

| Layer | Choice |
| --- | --- |
| Runtime | Node.js 20.17 or newer (required by `sqlite3` 6) |
| HTTP | Express 5 |
| Real-time | Socket.IO 4 |
| Storage | SQLite via `sqlite3` |
| Frontend | One `index.html` with vanilla JavaScript and CSS |

## Getting started

```bash
git clone https://github.com/mueez-78/realtime-chat-ubuntu.git
cd realtime-chat-ubuntu
npm install
node server.js
```

Open <http://localhost:3000>.

On first start the server creates `chat.db` in the working directory, applies the schema and seeds four servers (`DIT Lounge`, `Gaming`, `Study`, `Programming`). `DIT Lounge` and `Programming` are open. `Gaming` and `Study` are locked.

### Configuration

| Variable | Default | Description |
| --- | --- | --- |
| `PORT` | `3000` | Port the HTTP and WebSocket server listens on. It binds to `0.0.0.0`. |

The remaining limits are constants at the top of `server.js`:

| Constant | Value | Meaning |
| --- | --- | --- |
| `MAX_MESSAGE_LENGTH` | 500 | Characters per message |
| `MAX_USERNAME_LENGTH` | 24 | Characters per display name |
| `RATE_LIMIT_MAX_MESSAGES` / `RATE_LIMIT_WINDOW_MS` | 5 / 3000 | Messages allowed per user in the window |
| `MAX_HISTORY` | 50 | Messages sent to a client when it opens a channel |
| `MAX_STORED_PER_CHANNEL` | 100 | Messages kept per channel. Older ones are pruned on each new message. |
| `MAX_SERVERS` | 50 | Maximum number of servers |
| `MAX_PASSCODE_LENGTH` | 64 | Characters per server password |

## Usage

**Guests.** Enter a name on the welcome screen and pick a server. If the server is locked you are asked for its password. It is remembered in memory until the page is reloaded and is never written to `localStorage`.

**Admins.** Choose the admin option on the welcome screen and sign in with the admin credentials. Admin status is held on the server for that socket connection and is never read from anything the client sends. Admins skip server passwords. An admin can switch back to a guest identity without reloading.

### Message deletion

| Action | Who | Effect |
| --- | --- | --- |
| Delete | The message author, or any admin | Soft delete. The row stays in SQLite. Non-admin clients receive only `{ id, deleted: true }`. Admins still see the original text, who deleted it and when. |
| Delete permanently | Admin | The row is removed from the database and from every connected client. |
| Delete all in channel / server | Admin | Soft-deletes every active message in the channel or server. |

Authorship is decided on the server. Each connection gets a random token that is stored with the messages it sends and is never sent to any client. A user can therefore only delete messages sent from their own current connection. After a reconnect they lose the ability to delete earlier messages, and only an admin can.

## Architecture

```
.
├── server.js      Express + Socket.IO server, SQLite access, validation, moderation
├── index.html     Entire frontend (markup, CSS, JavaScript)
├── docs/          README screenshots
└── chat.db        Created at runtime, git-ignored
```

- **Registry.** Servers and channels live in the `servers` and `channels` tables and are loaded into memory at startup. The backend is the authority on which servers and channels exist. Client-supplied ids are always validated against it.
- **Rooms.** A socket joins a server room (`<serverId>`) for the member list and a channel room (`<serverId>:<channelId>`) for messages and typing events.
- **Migrations.** `migrateDatabase()` runs on every start. It creates missing tables and adds missing columns, so databases created by earlier versions keep working. Seed servers are inserted only if absent, so admin changes are not overwritten on restart.
- **Per-recipient shaping.** Deleted messages and reply previews are built per recipient on the server. The original text of a deleted message is never sent to non-admins.
- **Server passwords** are stored as salted `scrypt` hashes and never leave the backend. Failed attempts are rate-limited per IP.
- **Frontend.** User-supplied text is rendered with `textContent`, not as HTML. Avatars are resized to at most 150 px in the browser and re-validated on the server as `data:image/(png|jpeg|gif|webp);base64,…` under 150 KB.

### HTTP API

| Method | Path | Description |
| --- | --- | --- |
| `GET` | `/` | Serves `index.html` with `Cache-Control: no-store` |
| `GET` | `/api/servers` | Server and channel list with an `isLocked` flag. Password hashes are never included. |

Everything else goes over Socket.IO. The events are `set username`, `admin login`, `switch to guest`, `join server`, `join channel`, `chat message`, `typing`, `stop typing`, `delete message`, `delete message permanently`, `delete all messages`, `delete all server messages`, `create server`, `update server`, `set server passcode`, `rename channel` and `delete channel`. The server emits `login success`, `load history`, `chat message`, `message deleted`, `message purged`, `user list`, `servers updated`, `channel deleted`, `typing`, `stop typing`, `login error` and `rate limited`.

## Deployment notes

Read this section before exposing the app to the internet.

- **Change the admin credentials.** The admin username and password are constants (`ADMIN_USERNAME`, `ADMIN_PASSWORD`) in `server.js`. They are committed to the repository, so treat the defaults as public and replace them before deploying. Moving them to environment variables is a sensible next step.
- **TLS.** The app serves plain HTTP. Put it behind a reverse proxy such as Nginx or Caddy that terminates TLS and forwards WebSocket upgrades.
- **Client IP behind a proxy.** Login and password rate limiting use `socket.handshake.address`. Behind a reverse proxy this is the proxy's address, so all clients share one limit. Socket.IO does not read `X-Forwarded-For` unless you add that handling yourself.
- **Single process.** Typing state, connected users and rate-limit counters are held in memory, and one SQLite connection is shared. Do not run multiple instances behind a load balancer.
- **Backups.** Back up `chat.db`. Retention only keeps the latest 100 messages per channel, so history is not archival.

Example systemd unit for Ubuntu (adjust paths and user):

```ini
[Unit]
Description=Chit Chat
After=network.target

[Service]
WorkingDirectory=/opt/realtime-chat-ubuntu
ExecStart=/usr/bin/node server.js
Environment=PORT=3000
Restart=on-failure
User=chat

[Install]
WantedBy=multi-user.target
```

## Known limitations

- Guest names are not unique and are not authenticated. Only the admin name is reserved.
- Message times are formatted on the server in its local time zone and stored as plain text.
- There are no direct messages, file attachments, message editing or channel creation from the UI. Admins can create servers and rename or delete channels, but new channels cannot currently be added.
- There is no automated test suite (`npm test` is a placeholder).

## License

The `package.json` declares ISC. The repository does not include a `LICENSE` file yet.
