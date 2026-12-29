# lanting-channel-telegram

Lanting was called Havn up to its release 0.3.8, and this repository was `havn-channel-telegram`. This release works with Lanting 0.4.0 and later; the gateway versions this README names before 0.4.0 are Havn's.

A daemon that connects a Telegram bot to a [Lanting](https://github.com/amplimit/lanting) gateway: people message the bot in Telegram, and the Lanting agent bound to it answers there.

It runs as its own process, apart from the gateway, and talks to it over the gateway's channel protocol (a WebSocket at `/api/v1/channel`). It holds the bot token and an adapter token; it cannot read the gateway's credentials or reach the agents. Stopping it stops the bot and nothing else.

## What it does

- **Private chats** with the bot (1:1), and **groups and supergroups** (see "Groups" below). Posts in channels are dropped.
- **Text**, and **voice messages**: a voice message goes to the gateway as an audio file (`voice.ogg`), which the gateway transcribes when `[transcription]` is set in its config.toml (see [Voice messages](https://github.com/amplimit/lanting#voice-messages) in the Lanting README); the agent gets the transcript with the file, or a line saying it was not transcribed. Audio files are passed on the same way.
- **Locations, venues and contacts**, passed to the agent as such.
- **Stickers**: their emoji and set as text, and their picture as an image the agent can see when its model takes images. A sticker that moves (animated or video) gives its thumbnail; without one, or if the picture cannot be fetched, only the text comes. The picture is given each time the sticker comes, and counts toward the files a person may send (60 an hour; past that, only the text).
- **Polls**: the question, whether it is a quiz, open or closed and takes one or several answers, the votes in all, and each option with its votes (and the correct one of a quiz, when Telegram tells the bot).
- **Albums.** Photos or files sent together reach the agent as one message with all its files and captions, so it answers once. The daemon waits until no part has come for 1.5 seconds, or until the album has Telegram's 10 parts; a message or another album after an album in the same chat goes after it. Album parts are confirmed to Telegram only once their album has gone on, so a restart while they wait gets them again, along with any other message that came after the album's first part (which then reaches the agent twice).
- **Texts sent in quick succession.** Texts that come within 0.3 seconds of each other in a chat reach the agent as one message, with one reply. After a text of 3,500 characters or more the daemon waits 1.5 seconds, so a long paste that the Telegram app splits into several messages goes as one. Commands, button presses and other kinds of message go on at once, after what came before them; a reply or a forward starts a new message. Like album parts, they are confirmed to Telegram only once they have gone on.
- **Replies, quotes and forwards.** A message that replies to an earlier one starts with a line saying what it answers: the bot's message or the person's own, its text (or the part quoted, or what it was, such as a photo) cut to 500 characters. A reply to a message of another chat names where it came from. A forwarded message says who it was forwarded from: a person, a person who hides their account, a group or a channel.
- Everything a sender wrote that is shown in such a line (names, quoted texts, poll questions and options) is quoted and escaped and marked as user-supplied, so it cannot pass for the daemon's own words.
- **Files both ways.** A photo (its largest size), a document, a video, a video note, an audio file or an animation someone sends is downloaded from Telegram and saved in the agent's inbox by the gateway, which also reads the text of a PDF, Word document or spreadsheet; the caption comes with it. A file the agent sends is posted with its caption: an image Telegram can show (JPEG, PNG or WebP, at most 10 MB, width and height at most 10000 together and at most 20 to 1) as a photo in the chat, a GIF as an animation, anything else as a document; if Telegram refuses it as a photo, it goes as a document. Like messages, files wait when Telegram asks the bot to slow down. A caption over Telegram's 1024 characters goes on in a message after the file. Telegram lets bots download files of up to 20 MB; the gateway takes up to 25 MB. A file that cannot be passed on is named in the message, so the agent can say so.
- **A typing indicator** from when a message arrives until its reply is sent, sent again every 4 seconds (Telegram shows it for about 5), for at most 5 minutes. With several messages waiting, it shows until a reply has come for each.
- **Replies as they are written**, from a gateway of 0.2.15 or later. When the agent starts a reply, the daemon sends one message, "Replying…", with a **Stop** button under it, and edits it as the model writes, at most about once a second (every 5 seconds in a group, where Telegram allows a bot about 20 messages a minute, so the finished reply has room); a reply longer than one message goes on in the next, and the button moves to the last. The text the model writes before it uses a tool stays as a message of its own, keeping the button while the tool runs, and the reply goes on in a message below it. The finished reply takes the place of what was shown, and the button goes; if it cannot be put there (the message was deleted, Telegram kept refusing), what is not shown is sent in new messages (and then what was shown goes); when Telegram asks the bot to slow down, the finished reply waits as it asks (up to 30 seconds for each message, without holding up the other chats). **Stop** does what `/stop` does, for the same people, and the text written so far stays, followed by `(stopped)`. The button stays until the reply ends, as the gateway decides who may stop it; a person's presses within 5 seconds count once. One pressed after its reply ended stops nothing and is taken off. While the agent thinks, runs a tool or waits for an approval, the gateway says every minute that the reply is still being written; a reply that hears nothing for 3 minutes (the agent or the gateway went away) keeps what it showed and loses its button, and a message that only said "Replying…" goes. `/stop` still works then. `/stop` works as before. With an older gateway, replies come once written, as before.
- **Formatted replies.** The agent's Markdown is sent as Telegram HTML: bold, italic, strikethrough (`~~`; a single `~`, as in "3~5", stays text), inline code, code blocks with their language, links and block quotes. Headings become bold lines, lists keep their markers, task lists show `[x]` / `[ ]` and tables become a monospaced block, since Telegram has no tags for them. Any other markup is shown as typed. If Telegram refuses a message's formatting, that message is sent again as plain text.
- **Buttons.** Buttons the gateway puts under a message (such as **Approve** and **Deny** on a step waiting for approval) are shown under it, on the last part of a long reply. A press is answered at once, the buttons come off that message so it is pressed once, and the button's command goes to the gateway as if the person who pressed it had typed it, with the same checks.
- **Polls the agent asks.** A question of several answers from the gateway (the agent's `ask_choice`) is sent as a Telegram poll that is not anonymous and takes several answers. A vote goes to the gateway as the person's answer, and the poll is closed, so it is answered once. Polls are remembered while the daemon runs (the last 256): a vote in a poll sent before a restart is not passed on. If Telegram refuses the poll, the question goes as text with its options numbered.
- **The command menu.** The bot's `/` menu is set from the commands the gateway offers (`/new`, `/stop`, `/retry`, `/model`, ...), whenever the daemon connects.
- **Long replies** are split into several messages at paragraph, line or word breaks, in order, under Telegram's 4096 characters each; a code block cut in two is closed and opened again, so both parts show as code. When Telegram asks the bot to slow down, a part is sent again after the wait; if a part still cannot be sent, the person is told the rest did not come.
- **Kinds it cannot pass on** (a dice roll, a game, a story, paid media, a checklist) reach the gateway as a note, so a sender who is not paired is answered and the agent can tell one who is. Service messages (a pin, a timer change) are ignored.
- **Replies missed while disconnected.** When the daemon reconnects to the gateway, after the gateway or the daemon restarted or the connection dropped, it gets the replies sent meanwhile that the gateway kept (the last 5 minutes), in order, before any new one. It keeps the last reply it delivered in `<account_id>.state.json` in the unit's `StateDirectory` (or next to the config file, or at `--state`), so a restart resumes too. Each chat's replies are delivered in order, by a worker of the chat's own, so a chat Telegram asks the bot to slow down in holds up no other; a restart resumes from the earliest reply not delivered yet, and does not deliver again those after it that were. A reply is delivered twice only if the daemon stops between sending it and keeping it.
- **Long polling** (`getUpdates`): no public address, domain or certificate is needed.

Who may use the bot, what the commands do and how chats work is decided by the gateway: see [Channel Adapters](https://github.com/amplimit/lanting#channel-adapters), [Chat commands](https://github.com/amplimit/lanting#chat-commands) and [Invite codes](https://github.com/amplimit/lanting#invite-codes) in the Lanting README.

## Requirements

- A Lanting gateway, 0.4.0 or later (`lanting --version`).
- A Telegram bot: create one with [@BotFather](https://t.me/BotFather) (`/newbot`) and keep its token (`1234567890:AAH...`).
- Linux on x86_64 or aarch64 for the release binaries; elsewhere, Rust 1.94 or later to build the daemon.

## Setup

### 1. Declare the bot's account in the gateway

In the gateway's `config.toml` (`~/.config/lanting/config.toml` for the user the gateway runs as, `/root/.config/lanting/config.toml` under the systemd unit), add the account and bind it to an agent:

```toml
[[channels.telegram.accounts]]
id                = "acme-bot"
adapter_token_ref = "secret:channel:telegram:acme-bot"
bot_username      = "acme_bot"           # the bot's username, for the dashboard's connect links
dm_policy         = "allowlist"          # or "open": anyone who finds the bot
allow_from        = ["tg:123456789"]     # other people's Telegram user ids allowed to talk to it
admins            = ["tg:123456789"]     # people without a Lanting account who may use the admin commands (/model, /approve, ...)

[[bindings]]
agent_id   = "<id of the agent that answers, from `lanting agent list`>"
channel    = "telegram"
account_id = "acme-bot"
```

A sender id is `tg:` and the person's numeric Telegram user id (bots such as @userinfobot show it). Instead of listing everyone in `allow_from`, you can hand out one-time invite codes; see below.

Do not list your own Telegram account here to talk to your agent: connect it instead (step 7). An account in `allow_from` or admitted with an invite code is answered as someone else's, whoever it is.

Changes to `[[channels]]` and `[[bindings]]` apply when the gateway restarts: `systemctl restart lanting` under the systemd unit, `lanting gateway restart` for a gateway started with `lanting gateway start`.

### 2. Give the gateway and the daemon a shared adapter token

```bash
ADAPTER_TOKEN="$(openssl rand -base64 32 | tr -d '\n')"
lanting credential add channel:telegram "$ADAPTER_TOKEN" --name acme-bot
```

The `--name` is the account id, so the gateway finds it as `secret:channel:telegram:acme-bot`. Keep the token for the daemon's config.

### 3. Install the daemon

Download the release for the machine, check it and install the binary:

```bash
VERSION=0.4.0
asset="lanting-channel-telegram-$(uname -m)-unknown-linux-musl.tar.gz"
base="https://github.com/amplimit/lanting-channel-telegram/releases/download/v$VERSION"
curl -fL -O "$base/$asset" -O "$base/$asset.sha256"
sha256sum -c "$asset.sha256"
tar -xzf "$asset"
sudo install -m 755 lanting-channel-telegram /usr/local/bin/
```

The binary is static, so it runs on any Linux of its architecture whatever the glibc. The archive also holds `config.example.toml`, for the next step. To upgrade, install the new release the same way and `sudo systemctl restart lanting-channel-telegram`.

Or build it from source:

```bash
git clone https://github.com/amplimit/lanting-channel-telegram
cd lanting-channel-telegram
cargo build --release --locked
sudo install -m 755 target/release/lanting-channel-telegram /usr/local/bin/
```

### 4. Configure the daemon

Create a user for it, and its config readable by that user only (it holds both tokens):

```bash
sudo useradd --system --no-create-home --shell /usr/sbin/nologin lanting-tg
sudo install -d -m 755 /etc/lanting-channel-telegram
sudo install -m 600 -o lanting-tg -g lanting-tg config.example.toml /etc/lanting-channel-telegram/config.toml
sudoedit /etc/lanting-channel-telegram/config.toml
```

```toml
bot_token     = "1234567890:AAH..."         # from BotFather
lanting_gateway  = "ws://127.0.0.1:8080"       # the gateway's `listen` address; wss:// behind TLS
adapter_token = "<the ADAPTER_TOKEN above>"
channel_id    = "telegram"                  # as in [[channels.telegram.accounts]]
account_id    = "acme-bot"                  # the account's id

# Seconds Telegram holds a long poll open (at most 50; default 25).
poll_timeout_seconds = 25

# The Bot API's address: Telegram's (the default), or another server that speaks it,
# such as telegram-bot-api run without --local. https://, or http:// to this machine only.
# bot_api = "https://api.telegram.org"
```

### 5. Run it under systemd

```ini
# /etc/systemd/system/lanting-channel-telegram.service
[Unit]
Description=Lanting channel adapter for Telegram
After=network.target lanting.service
Wants=lanting.service

[Service]
ExecStart=/usr/local/bin/lanting-channel-telegram --config /etc/lanting-channel-telegram/config.toml
Restart=always
RestartSec=5
User=lanting-tg
# Where it keeps the last reply delivered, to resume after a restart.
StateDirectory=lanting-channel-telegram
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now lanting-channel-telegram
sudo journalctl -u lanting-channel-telegram -f
```

### 6. Let people in

With `dm_policy = "allowlist"`, only senders in `allow_from` and senders admitted with an invite code may use the bot. Create a code on the gateway host and give it to the person; they send it to the bot once. These commands open the gateway's database through the config of the user who runs them, so run them as the user the gateway runs as (root under the systemd unit: `sudo -i` first):

```bash
lanting invite create --channel telegram --account acme-bot              # expires in 24h
lanting access list --channel telegram --account acme-bot                # who may talk to it, and who each is linked to
lanting access revoke --channel telegram --account acme-bot tg:123456789 # take it back
```

### 7. Connect your own account

Letting a Telegram account talk to the bot (`allow_from`, an invite code, `dm_policy = "open"`) does not tell Lanting whose it is: the gateway answers it as someone other than the agent's owner. For the account you use yourself, open the agent's settings page in the dashboard, then **chat apps** > **connect**, and open the link it shows (`https://t.me/<bot_username>?start=<code>`) or send the bot `/start <code>` (a bare code is passed on to the agent when the bot already answers you); the bot replies "Connected to Lanting account <name>." Do this even if the bot already answers you; the account stays admitted as before, and **chat apps** then lists it.

Until it is connected, the bot treats you as someone else (see [Channel Adapters](https://github.com/amplimit/lanting#channel-adapters) and [Tools in other people's conversations](https://github.com/amplimit/lanting#tools-in-other-peoples-conversations) in the Lanting README):

- the agent's shell, file and memory tools wait for your approval, which reaches only the dashboard's web chat;
- nothing you say there changes the agent's memory;
- the admin commands (`/model`, ...) need your id in `admins`, and even then the calls that wait for the owner (shell, files, memory, MCP) are approved only from the web chat;
- these chats are not listed in the web chat nor searched with your others.

## Managed mode

A chat app the operator connects from the dashboard (Lanting's `/settings/chat-apps`, see [Chat apps kept by the gateway](https://github.com/amplimit/lanting/blob/main/docs/en/channels.md#chat-apps-from-the-dashboard)) is not set up as above: the gateway keeps its bot token, runs the daemon itself as the systemd instance `lanting-channel-telegram@<account>.service`, and sends it the token over the channel WebSocket. Steps 1 to 5 are then not needed; `sudo lanting channel install telegram` installs the binary and the unit's template.

The daemon runs in managed mode when it is started without `--config` (nor `LANTING_TG_CONFIG`) and with `LANTING_MANAGED=1` (or `true`; unset, empty, `0` or `false` is not managed mode, and any other value stops it at start). It then reads, from the environment the gateway gives it:

| Variable | What it is |
|----------|------------|
| `LANTING_CHANNEL_ID`, `LANTING_ACCOUNT_ID` | the chat app's channel (`telegram`) and id |
| `LANTING_ADAPTER_TOKEN` | the adapter token the gateway made for it |
| `LANTING_GATEWAY_SOCKET` | the gateway's Unix socket (`/run/lanting/channel.sock`): the daemon connects over it, and its files go over it too. The gateway sends the bot token only there, and only to the instance it started |
| `LANTING_GATEWAY` | the gateway's `ws://` address, used only without `LANTING_GATEWAY_SOCKET` (a daemon run by hand where the gateway runs none; the gateway sends the token over TCP only from loopback or through TLS) |
| `STATE_DIRECTORY` | set by systemd: the last reply delivered and what is known of the groups are kept there, as above |
| `LANTING_TG_BOT_API` | optional: another Bot API server, as `bot_api` above (`https://`, or `http://` to this machine only) |

What it does:

- **Waits for the settings.** It connects asking for them (`managed=true` on the upgrade, with `since` and `writing=true` as always), and asks nothing of Telegram before the gateway's `settings` frame gives it a `bot_token`.
- **Says how the bot is.** It sends the gateway a `status` frame as that changes, with the revision of the settings it runs with: `connecting` while it tries the token (`getMe`), `connected` once Telegram takes it and while polls go through, `auth_failed` when Telegram refuses it, `failed` when the gateway sent no token (none is set, or it was withheld, with why) or Telegram cannot be reached (it tries again after 5 seconds, then twice as long each time, up to a minute). The dashboard shows the last error. No status, and no line of the log, holds the bot token or the adapter token: what it says of an error has the token, its secret part and anything that looks like a bot token taken out, on one line, cut to 500 characters.
- **Takes new settings in place.** A `settings` frame of a greater revision (or of the same one with other contents, as the token sent to a session it was withheld from before) starts the bot's side again without leaving the process or the WebSocket: the poll of updates stops, the new token is tried, and once Telegram takes it every part of the daemon uses it, the command menu is set again, and polling starts again. One of a lower revision, or the same one again as a session opens, is not run: the gateway is told the last status again. While the bot is not connected, replies from the gateway wait (up to 1024, the oldest let go past that) and are delivered once it is; replies being written are not shown until then. A token of another bot forgets what was known of the groups.
- Without `LANTING_MANAGED`, or with `--config`, the daemon runs from its config file as before.

To check that a release has managed mode, run it with `--capabilities`: it prints `{"managed":1}` (the version of managed mode it speaks) and exits. A release without managed mode does not know the flag and exits with an error.

## Releases

Each release has, for each target, `lanting-channel-telegram-<target>.tar.gz`, its `.sha256` and its minisign signature `.minisig`, made with the key of Lanting's official releases (the one `lanting channel install` verifies with). Check one by hand with the public key Lanting ships:

```bash
minisign -V -P RWS7a4//iMzKWzKTcFT0tsbU95UnmhjCdfdRahu5Yd/H3VOZJ1et6yEG -m "$asset"
```

## Check that it works

The log shows the connection to the gateway:

```
INFO lanting_channel_telegram: lanting WS connected
```

Then message the bot in Telegram; the bound agent answers, and typing `/` shows its commands.

If it does not answer:

1. `lanting doctor` checks the gateway; `lanting agent list` shows whether the bound agent exists and runs (as the gateway's user, as above).
2. In the daemon's log, a refused connection means the adapter token does not match the credential, or `channel_id` / `account_id` do not match an account in the gateway's config.
3. In the gateway's log (`journalctl -u lanting`), a message from a sender who is not allowed is refused there: add them to `allow_from` or give them an invite code.

If the bot answers you but treats you as someone else (it asks your approval in the web chat for its own tools, does not remember what you tell it, or refuses `/model`), your account is admitted but not connected: see step 7. `lanting access list` shows `linked="<name>"` beside a sender let in by `allow_from` or an invite that is connected, and nothing beside one that is not.

## Groups

Add the bot to a group, and let the group use it on the gateway: the account's `group_policy` in the gateway's config.toml (`off` by default), `allow_groups`, or the agent's settings page (see [Group chats](https://github.com/amplimit/lanting#group-chats) in the Lanting README). Each group message goes to the gateway with the group (`tg:<chat id>`, its title, the sender's name) and whether it addresses the bot:

- it names the bot (`@acme_bot`, in any case, or a mention of the bot that has no username),
- it replies to one of the bot's messages,
- or it is a command, with no bot's name or with this bot's (`/new` or `/new@acme_bot`; `/new@other_bot` is not).

The gateway answers only those, as a reply to the message it answers. Group messages go on only to a gateway that says it takes them (from Lanting 0.2.8): an older one would take them for private messages, so until then they are dropped. At start the daemon waits up to 30 seconds for the gateway to say so before it reads any message; after moving the gateway back to an older version, restart the daemon. The daemon asks Telegram who the bot is (`getMe`) when it starts, and waits until it can; a token Telegram refuses stops it.

- A message that does not address the bot goes on as its text (or a word for what it is, such as «a photo»), without its files, which are not fetched.
- An album is gathered into one message as in a private chat; texts are not, since texts in a row may be several people's.
- A message an anonymous admin or a channel sends on behalf of a chat is that chat's: its id and title are the sender's. A channel's post Telegram forwards into its discussion group does not address the bot.
- The files of a message to the bot are sent for the group, which the gateway lets in instead of the sender.

**Privacy mode.** It is on by default, and it is fixed for each group when the bot is added to it. While it is, Telegram gives the bot in a group only service messages (members joining and leaving, pins, a new title), commands meant for it (`/help@acme_bot`, or `/help` when it was the last bot to write there), replies to its messages and to messages meant for it, and messages sent via it: a mention that is not a reply never reaches it. To mention the bot, turn privacy mode off with BotFather (`/setprivacy`, Disable), then remove the bot from each group and add it again, as only that applies the change to a group; a group the gateway let in stays let in. The bot then sees the other messages too, which the gateway keeps as context for the next message that addresses it (the last 30). A bot that is a group administrator sees every message whatever the mode.

The daemon reads the mode from `getMe` when it starts, warning in its log while it is on. It learns, for each group, whether the bot sees every message there from Telegram's `my_chat_member` updates about the bot itself: as a member, it sees what privacy mode gave as it was added (`getMe` is asked whenever it is added, waiting at most 5 seconds); an administrator sees every message, and one made a member again goes back to what it was added with (or to what a message showed while it was a member); a bot that leaves, is removed, or is restricted out of the group is forgotten. A group the bot was in before this version, or whose join it missed, is known only once the bot is made an administrator there or a message a bot in privacy mode never gets comes (one that says something and is not a reply, a command, an automatic forward, sent via a bot or to this bot): so it stays unknown while the bot is a member in privacy mode there. What it learned is kept beside the state file (`<state>.groups`), so a restart keeps it, and moves with a group that becomes a supergroup. Each group message says what is known (`sees_all`). Service messages are not passed on. While the bot does not see every message in a group, the gateway's welcome asks members to reply to the bot or send it a command, the owner who lets the group in is told how to turn privacy mode off, and the agent's settings page marks the group.

No typing indicator shows in a group: a message there may get no reply.

## Limitations

- Posts in channels are dropped.
- A poll the agent sends in a group is answered only by votes in a private chat: a vote in a group is not passed on. Buttons work in groups.
- An edited message is not passed on: the agent answered the original, and acting on edits would repeat its work. Send a new message instead.
- A voice message that cannot be downloaded from Telegram reaches the agent only as a note asking for it again.
- Images in a reply that are not files the agent sent are shown as text (`[image: <url>]`).
- A location, a place or a contact is passed on as such, without the line saying what it replies to or who it was forwarded from.
- Long polling only, no webhook.

## License

Apache License 2.0; see [LICENSE](LICENSE).
