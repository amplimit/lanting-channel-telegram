//! Managed mode (lanting issue #519): the gateway runs this adapter for a
//! chat app it keeps, and sends it the bot token over the channel
//! WebSocket, so the daemon has no config file.
//!
//! It runs so without `--config` and with `LANTING_MANAGED=1`, reading
//! `LANTING_CHANNEL_ID`, `LANTING_ACCOUNT_ID` and `LANTING_ADAPTER_TOKEN`,
//! and connects over the Unix socket `LANTING_GATEWAY_SOCKET` (where the
//! gateway runs it; the gateway sends the secrets there only to the
//! instance it started), else to `LANTING_GATEWAY`. It asks for the
//! settings with `managed=true` on the upgrade, and starts its side of
//! Telegram only once they come. Each newer `settings` starts it again in
//! place, keeping the WebSocket and the replies on their way: the poll of
//! updates stops, the new token is tried with `getMe`, and once Telegram
//! takes it every client of the daemon uses it. It tells the gateway how
//! it is doing with `status` (`connecting`, `connected`, `auth_failed`,
//! `failed`), with the revision of the settings it runs with; no status
//! and no log line holds the bot token or the adapter token.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context as _, Result};
use tokio::sync::mpsc;
use tracing::{info, warn};

use crate::gateway::Gateway;
use crate::lanting_ws::{Delivered, WsClient, WsConfig};
use crate::telegram::{Telegram, TelegramUser};
use crate::types::{ChannelFrame, ChannelSettings, ChannelState, ChannelStatus};

/// What `--capabilities` prints: the version of managed mode the adapter
/// speaks (`lanting channel install` checks a release has it).
pub const CAPABILITIES: &str = r#"{"managed":1}"#;

/// The Bot API, unless `LANTING_TG_BOT_API` names another.
const BOT_API: &str = "https://api.telegram.org";
const POLL_TIMEOUT_SECONDS: u64 = 25;
/// The secret Telegram's chat apps have.
const BOT_TOKEN: &str = "bot_token";
/// Replies held while the bot is not connected, at most: past it the
/// oldest are let go (the gateway keeps them for a while, and a restart
/// resumes from before them).
const HELD_REPLIES: usize = 1024;
/// How long `getMe` is tried again after Telegram could not be reached:
/// from the first, doubling to the second.
const RETRY_FIRST: Duration = Duration::from_secs(5);
const RETRY_MOST: Duration = Duration::from_secs(60);
/// How long the settings are waited for before the log says they have not
/// come.
const SETTINGS_WITHIN: Duration = Duration::from_secs(60);
/// Characters of a status's error at most.
const ERROR_CHARS: usize = 500;

/// Whether managed mode is asked for: `LANTING_MANAGED` is `1` or `true`;
/// unset, empty, `0` or `false` is not. Any other value is an error, not a
/// guess either way.
pub fn requested() -> Result<bool> {
    match std::env::var("LANTING_MANAGED") {
        Ok(value) => managed_flag(&value),
        Err(std::env::VarError::NotPresent) => Ok(false),
        Err(std::env::VarError::NotUnicode(_)) => {
            anyhow::bail!("LANTING_MANAGED is not UTF-8: set it to 1 or true, or 0, false or empty")
        }
    }
}

fn managed_flag(value: &str) -> Result<bool> {
    let value = value.trim();
    if value == "1" || value.eq_ignore_ascii_case("true") {
        Ok(true)
    } else if value.is_empty() || value == "0" || value.eq_ignore_ascii_case("false") {
        Ok(false)
    } else {
        anyhow::bail!(
            "LANTING_MANAGED is {value:?}: set it to 1 or true for managed mode, or 0, false or \
             empty for none"
        )
    }
}

/// What the gateway gives the adapter it runs, in its environment.
pub struct Managed {
    pub channel_id: String,
    pub account_id: String,
    pub adapter_token: String,
    /// The gateway's Unix socket, over which it sends the secrets.
    pub socket: Option<PathBuf>,
    /// The gateway's WebSocket URL, used only without `socket`.
    pub gateway: Option<String>,
    pub bot_api: String,
    /// systemd's `StateDirectory`: where the last reply delivered is kept.
    pub state_dir: Option<PathBuf>,
}

// By hand: the adapter token stays out of logs.
impl std::fmt::Debug for Managed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Managed")
            .field("channel_id", &self.channel_id)
            .field("account_id", &self.account_id)
            .field("socket", &self.socket)
            .field("gateway", &self.gateway)
            .field("bot_api", &self.bot_api)
            .field("state_dir", &self.state_dir)
            .finish_non_exhaustive()
    }
}

impl Managed {
    pub fn from_env() -> Result<Self> {
        Self::from_vars(|name| std::env::var(name).ok())
    }

    fn from_vars(var: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let given = |name: &str| var(name).filter(|v| !v.trim().is_empty());
        let need = |name: &str| {
            given(name).with_context(|| {
                format!("{name} is not set (LANTING_MANAGED is: the gateway gives it)")
            })
        };
        let channel_id = need("LANTING_CHANNEL_ID")?;
        let account_id = need("LANTING_ACCOUNT_ID")?;
        let adapter_token = need("LANTING_ADAPTER_TOKEN")?;
        for (label, value) in [
            ("LANTING_CHANNEL_ID", &channel_id),
            ("LANTING_ACCOUNT_ID", &account_id),
        ] {
            if value.contains('|') {
                anyhow::bail!("{label} must not contain `|`; got {value:?}");
            }
        }
        let socket = given("LANTING_GATEWAY_SOCKET").map(PathBuf::from);
        let gateway = given("LANTING_GATEWAY");
        if socket.is_none() && gateway.is_none() {
            anyhow::bail!(
                "neither LANTING_GATEWAY_SOCKET nor LANTING_GATEWAY is set: the adapter has no \
                 gateway to connect to"
            );
        }
        let bot_api = match given("LANTING_TG_BOT_API") {
            Some(api) => crate::config::bot_api(api.trim()).context("LANTING_TG_BOT_API")?,
            None => BOT_API.to_string(),
        };
        // systemd sets it to the unit's StateDirectory (the first, when
        // there are several).
        let state_dir = given("STATE_DIRECTORY")
            .and_then(|dirs| dirs.split(':').next().map(PathBuf::from))
            .filter(|dir| !dir.as_os_str().is_empty());
        Ok(Self {
            channel_id,
            account_id,
            adapter_token,
            socket,
            gateway,
            bot_api,
            state_dir,
        })
    }
}

/// Run in managed mode until stopped.
pub async fn run(managed: Managed, state: Option<PathBuf>) -> Result<()> {
    info!(
        channel = %managed.channel_id,
        account = %managed.account_id,
        socket = ?managed.socket,
        gateway = ?managed.socket.is_none().then_some(managed.gateway.as_deref()).flatten(),
        "lanting-channel-telegram starting in managed mode"
    );
    let state = state.or_else(|| {
        managed
            .state_dir
            .as_ref()
            .map(|dir| Delivered::file_in(dir, &managed.account_id))
    });
    if state.is_none() {
        warn!(
            "no STATE_DIRECTORY nor --state: a restart does not resume from the last reply \
             delivered"
        );
    }
    crate::keep_groups_beside(state.as_deref());
    let delivered = Arc::new(Delivered::load(state, &managed.account_id));
    let gateway = files_client(&managed)?;
    let ws = WsClient::spawn(WsConfig {
        gateway_url: match (&managed.socket, &managed.gateway) {
            (None, Some(url)) => url.clone(),
            _ => "ws://localhost".to_string(),
        },
        socket: managed.socket.clone(),
        managed: true,
        adapter_token: managed.adapter_token.clone(),
        channel_id: managed.channel_id.clone(),
        account_id: managed.account_id.clone(),
        delivered: Arc::clone(&delivered),
    });
    let WsClient {
        outbound_tx,
        inbound_rx,
    } = ws;

    // No token until the settings come: nothing is asked of Telegram
    // before.
    let tg = Telegram::new(&managed.bot_api, "", POLL_TIMEOUT_SECONDS)
        .context("Telegram client init")?;
    let typing = crate::Typing::of(&tg);
    let (to_loop, from_supervisor) = mpsc::channel::<ChannelFrame>(128);
    let outbound_task = tokio::spawn(crate::lanting_outbound_loop(
        tg.clone(),
        gateway.clone(),
        from_supervisor,
        typing.clone(),
        delivered,
    ));
    let platform = Platform {
        tg,
        gateway,
        to_gateway: outbound_tx.clone(),
        account_id: managed.account_id.clone(),
        typing,
        seq: Arc::new(AtomicU64::new(1)),
        offset: Arc::new(AtomicI64::new(0)),
        reporter: Reporter::spawn(outbound_tx.clone(), managed.account_id.clone()),
    };
    let supervisor = tokio::spawn(supervise(platform, inbound_rx, to_loop));

    tokio::select! {
        _ = tokio::signal::ctrl_c() => info!("received Ctrl-C, shutting down"),
        r = outbound_task => warn!(result = ?r, "lanting outbound loop exited unexpectedly"),
        r = supervisor => warn!(result = ?r, "managed mode's supervisor exited unexpectedly"),
    }
    drop(outbound_tx);
    Ok(())
}

#[cfg(unix)]
fn files_client(managed: &Managed) -> Result<Gateway> {
    match (&managed.socket, &managed.gateway) {
        (Some(socket), _) => Gateway::over_socket(
            socket,
            &managed.adapter_token,
            &managed.channel_id,
            &managed.account_id,
        ),
        (None, Some(url)) => Gateway::new(
            url,
            &managed.adapter_token,
            &managed.channel_id,
            &managed.account_id,
        ),
        (None, None) => anyhow::bail!("no gateway to connect to"),
    }
    .context("lanting gateway client init")
}

#[cfg(not(unix))]
fn files_client(managed: &Managed) -> Result<Gateway> {
    match (&managed.socket, &managed.gateway) {
        (Some(socket), _) => anyhow::bail!(
            "{} is a Unix socket, which this system has not",
            socket.display()
        ),
        (None, Some(url)) => Gateway::new(
            url,
            &managed.adapter_token,
            &managed.channel_id,
            &managed.account_id,
        )
        .context("lanting gateway client init"),
        (None, None) => anyhow::bail!("no gateway to connect to"),
    }
}

/// What a start of the bot's side needs.
#[derive(Clone)]
struct Platform {
    /// The client every task of the daemon shares: given the token once
    /// Telegram takes it.
    tg: Telegram,
    gateway: Gateway,
    to_gateway: mpsc::Sender<ChannelFrame>,
    account_id: String,
    typing: crate::Typing,
    /// Inbound frames are numbered across starts.
    seq: Arc<AtomicU64>,
    /// Where the next start's poll of updates starts: kept across the
    /// starts of one bot, from 0 for another.
    offset: Arc<AtomicI64>,
    reporter: Reporter,
}

/// A start whose token Telegram took.
struct Up {
    start: u64,
    probe: Telegram,
    me: TelegramUser,
    token: String,
    revision: u64,
}

/// A task given up when this is dropped.
struct Task(tokio::task::JoinHandle<()>);

/// The bot's side as it runs: trying a token, or polling with one.
#[derive(Default)]
struct Side {
    starting: Option<Task>,
    polling: Option<Task>,
}

impl Drop for Task {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Between the gateway and the outbound loop: takes the settings, starts
/// the bot's side with each newer one, and holds the replies while the bot
/// is not connected.
#[allow(clippy::too_many_lines)]
async fn supervise(
    platform: Platform,
    mut from_gateway: mpsc::Receiver<ChannelFrame>,
    to_loop: mpsc::Sender<ChannelFrame>,
) {
    let (up_tx, mut up_rx) = mpsc::channel::<Up>(4);
    // The settings run with, and the start that runs them.
    let mut running: Option<ChannelSettings> = None;
    let mut starts: u64 = 0;
    let mut side = Side::default();
    let mut up = false;
    let mut bot: Option<i64> = None;
    let mut commands: Option<crate::types::ChannelCommands> = None;
    let mut held: VecDeque<ChannelFrame> = VecDeque::new();
    let no_settings = tokio::time::sleep(SETTINGS_WITHIN);
    tokio::pin!(no_settings);
    let mut said_so = false;
    loop {
        tokio::select! {
            () = &mut no_settings, if running.is_none() && !said_so => {
                said_so = true;
                warn!(
                    "no settings from the gateway yet: it may predate managed mode (Lanting \
                     issue #519), refuse the adapter token, or not keep this chat app; the bot \
                     starts once they come"
                );
            }
            frame = from_gateway.recv() => {
                let Some(frame) = frame else {
                    return;
                };
                match frame {
                    ChannelFrame::Settings(settings) => {
                        if !newer(running.as_ref(), &settings) {
                            // A session opened again: it is told how the bot is.
                            platform.reporter.again();
                            continue;
                        }
                        info!(
                            revision = settings.revision,
                            "settings from the gateway; starting the bot's side with them"
                        );
                        starts += 1;
                        platform.reporter.begin(starts);
                        side.polling = None;
                        up = false;
                        side.starting = Some(Task(tokio::spawn(start(
                            platform.clone(),
                            settings.clone(),
                            starts,
                            up_tx.clone(),
                        ))));
                        running = Some(settings);
                    }
                    ChannelFrame::Commands(c) => {
                        commands = Some(c.clone());
                        if up && to_loop.send(ChannelFrame::Commands(c)).await.is_err() {
                            return;
                        }
                    }
                    ChannelFrame::Outbound(o) => {
                        if up {
                            if to_loop.send(ChannelFrame::Outbound(o)).await.is_err() {
                                return;
                            }
                        } else {
                            if held.len() == HELD_REPLIES {
                                held.pop_front();
                                warn!(
                                    "the bot is not connected and {HELD_REPLIES} replies wait; \
                                     letting the oldest go"
                                );
                            }
                            held.push_back(ChannelFrame::Outbound(o));
                        }
                    }
                    // A reply being written is shown only while the bot is
                    // connected: it ends in an outbound, which is held.
                    ChannelFrame::Writing(w) => {
                        if up && to_loop.send(ChannelFrame::Writing(w)).await.is_err() {
                            return;
                        }
                    }
                    other => {
                        if to_loop.send(other).await.is_err() {
                            return;
                        }
                    }
                }
            }
            Some(started) = up_rx.recv() => {
                if started.start != starts {
                    continue;
                }
                side.starting = None;
                platform.tg.take_token(&started.probe);
                if bot.is_some_and(|id| id != started.me.id) {
                    info!(
                        "the token is of another bot: forgetting what was known of the groups, \
                         and reading its updates from the first"
                    );
                    crate::forget_groups();
                    platform.offset.store(0, Ordering::Relaxed);
                }
                bot = Some(started.me.id);
                info!(
                    bot = started.me.username.as_deref().unwrap_or_default(),
                    revision = started.revision,
                    "telegram bot identified"
                );
                if !crate::note_privacy(&started.me) {
                    warn!("privacy mode is on: {}", crate::PRIVACY_ADVICE);
                }
                side.polling = Some(Task(tokio::spawn(poll(platform.clone(), started))));
                up = true;
                if let Some(c) = &commands
                    && to_loop.send(ChannelFrame::Commands(c.clone())).await.is_err()
                {
                    return;
                }
                while let Some(frame) = held.pop_front() {
                    if to_loop.send(frame).await.is_err() {
                        return;
                    }
                }
            }
        }
    }
}

/// Whether `settings` are to be run, in the place of `running`: a greater
/// revision, or the same with other contents (the secrets withheld from
/// one session and sent to the next).
fn newer(running: Option<&ChannelSettings>, settings: &ChannelSettings) -> bool {
    match running {
        None => true,
        Some(running) => {
            settings.revision > running.revision
                || settings.revision == running.revision && settings != running
        }
    }
}

/// Start the bot's side with `settings`: its token tried with `getMe`
/// until Telegram takes it or refuses it.
async fn start(platform: Platform, settings: ChannelSettings, start: u64, up: mpsc::Sender<Up>) {
    let revision = settings.revision;
    let reporter = &platform.reporter;
    let unknown: Vec<&String> = settings.settings.keys().collect();
    if !unknown.is_empty() {
        warn!(
            ?unknown,
            "settings a Telegram bot does not take; ignoring them"
        );
    }
    let Some(token) = settings
        .secrets
        .get(BOT_TOKEN)
        .map(|t| t.trim().to_string())
        .filter(|t| !t.is_empty())
    else {
        let error = match &settings.withheld {
            Some(why) => format!(
                "the gateway did not send the bot token: {}",
                clean(why, &[])
            ),
            None => "no bot token is set for this chat app".to_string(),
        };
        warn!(revision, "{error}");
        reporter.report(start, ChannelState::Failed, Some(error), revision);
        return;
    };
    let probe = platform.tg.with_token(&token);
    reporter.report(start, ChannelState::Connecting, None, revision);
    let mut wait = RETRY_FIRST;
    loop {
        match probe.get_me().await {
            Ok(me) => {
                let _ = up
                    .send(Up {
                        start,
                        probe,
                        me,
                        token,
                        revision,
                    })
                    .await;
                return;
            }
            Err(e) if Telegram::refused_token(&e) => {
                let error = clean(
                    &format!("Telegram refused the bot token: {}", said(&e)),
                    &[&token],
                );
                warn!(revision, error = %error, "telegram getMe refused the bot token");
                reporter.report(start, ChannelState::AuthFailed, Some(error), revision);
                return;
            }
            Err(e) => {
                let error = clean(&format!("Telegram could not be reached: {e:#}"), &[&token]);
                warn!(
                    revision,
                    error = %error,
                    retry_s = wait.as_secs(),
                    "telegram getMe failed; trying again"
                );
                reporter.report(start, ChannelState::Failed, Some(error), revision);
                tokio::time::sleep(wait).await;
                wait = (wait * 2).min(RETRY_MOST);
            }
        }
    }
}

/// The bot's poll of updates, with what it finds told to the gateway.
async fn poll(platform: Platform, started: Up) {
    let Up {
        start,
        me,
        token,
        revision,
        ..
    } = started;
    let reporter = platform.reporter.clone();
    reporter.report(start, ChannelState::Connected, None, revision);
    let polled = move |failed: Option<&anyhow::Error>| match failed {
        None => reporter.report(start, ChannelState::Connected, None, revision),
        Some(e) if Telegram::refused_token(e) => reporter.report(
            start,
            ChannelState::AuthFailed,
            Some(clean(
                &format!("Telegram refused the bot token: {}", said(e)),
                &[&token],
            )),
            revision,
        ),
        Some(e) => reporter.report(
            start,
            ChannelState::Failed,
            Some(clean(
                &format!("Telegram's updates could not be read: {e:#}"),
                &[&token],
            )),
            revision,
        ),
    };
    let ended = crate::telegram_inbound_loop(
        platform.tg,
        platform.gateway,
        platform.to_gateway,
        platform.account_id,
        platform.typing,
        Arc::new(me),
        platform.seq,
        platform.offset,
        polled,
    )
    .await;
    if let Err(e) = ended {
        warn!(error = %e, "telegram inbound loop ended");
    }
}

/// What Telegram said of `e`: its description, after `ok=false: `.
fn said(e: &anyhow::Error) -> String {
    let all = format!("{e:#}");
    match all.split_once("ok=false: ") {
        Some((_, said)) => said.to_string(),
        None => all,
    }
}

/// `text` for a status: on one line, without any of `secrets` or anything
/// that looks like a bot token, and at most [`ERROR_CHARS`] characters.
fn clean(text: &str, secrets: &[&str]) -> String {
    let mut out = text.replace(['\r', '\n'], " ");
    for secret in secrets {
        let secret = secret.trim();
        if secret.is_empty() {
            continue;
        }
        out = out.replace(secret, "[secret]");
        // The part after the bot's id, alone.
        if let Some((_, rest)) = secret.split_once(':')
            && rest.len() >= 8
        {
            out = out.replace(rest, "[secret]");
        }
    }
    let out = without_bot_tokens(&out);
    match out.char_indices().nth(ERROR_CHARS) {
        Some((at, _)) => out[..at].to_string(),
        None => out,
    }
}

/// `text` with what looks like a bot token (`<5 digits or more>:<30 or
/// more of letters, digits, '_' and '-'>`) as `[secret]`.
fn without_bot_tokens(text: &str) -> String {
    let b = text.as_bytes();
    let token_char = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c == b'-';
    let mut out = String::with_capacity(text.len());
    let (mut copied, mut i) = (0, 0);
    while i < b.len() {
        if b[i] == b':' {
            let mut from = i;
            while from > 0 && b[from - 1].is_ascii_digit() {
                from -= 1;
            }
            let mut to = i + 1;
            while to < b.len() && token_char(b[to]) {
                to += 1;
            }
            if i - from >= 5 && to - (i + 1) >= 30 {
                out.push_str(&text[copied..from]);
                out.push_str("[secret]");
                copied = to;
                i = to;
                continue;
            }
        }
        i += 1;
    }
    out.push_str(&text[copied..]);
    out
}

/// Tells the gateway how the bot is, in order, each change once; what a
/// start given up for a later one still says is dropped.
#[derive(Clone)]
struct Reporter {
    tx: mpsc::UnboundedSender<Report>,
}

enum Report {
    /// The start numbered so begins: what those before say is dropped.
    Begin(u64),
    /// From the start numbered so.
    Status(u64, ChannelStatus),
    /// The last status again, to a session that opened since.
    Again,
}

impl Reporter {
    fn spawn(to_gateway: mpsc::Sender<ChannelFrame>, account_id: String) -> Self {
        let (tx, mut rx) = mpsc::unbounded_channel::<Report>();
        tokio::spawn(async move {
            let mut last: Option<ChannelStatus> = None;
            let mut latest: u64 = 0;
            while let Some(report) = rx.recv().await {
                let status = match report {
                    Report::Begin(start) => {
                        latest = start;
                        continue;
                    }
                    Report::Status(start, status) => {
                        if start < latest || last.as_ref() == Some(&status) {
                            continue;
                        }
                        latest = start;
                        last = Some(status.clone());
                        status
                    }
                    Report::Again => match &last {
                        Some(status) => status.clone(),
                        None => continue,
                    },
                };
                let status = ChannelStatus {
                    account_id: account_id.clone(),
                    ..status
                };
                if to_gateway.send(ChannelFrame::Status(status)).await.is_err() {
                    return;
                }
            }
        });
        Self { tx }
    }

    fn report(&self, start: u64, state: ChannelState, error: Option<String>, revision: u64) {
        let _ = self.tx.send(Report::Status(
            start,
            ChannelStatus {
                account_id: String::new(),
                state,
                error,
                revision: Some(revision),
            },
        ));
    }

    fn begin(&self, start: u64) {
        let _ = self.tx.send(Report::Begin(start));
    }

    fn again(&self) {
        let _ = self.tx.send(Report::Again);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncRead, AsyncWrite};

    const GOOD: &str = "123456:AAHdqTcvCH1vGWJxfSeofSAs0K5PALDsawZ";
    const OTHER: &str = "654321:BBHdqTcvCH1vGWJxfSeofSAs0K5PALDsawY";
    const BAD: &str = "999999:ZZHdqTcvCH1vGWJxfSeofSAs0K5PALDsawX";
    /// A new token of `GOOD`'s bot.
    const SAME: &str = "123456:CCHdqTcvCH1vGWJxfSeofSAs0K5PALDsawW";
    const ADAPTER_TOKEN: &str = "adapter-token-3f9a7c1e5b";

    fn vars(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let pairs: Vec<(String, String)> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        move |name| {
            pairs
                .iter()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.clone())
        }
    }

    #[test]
    fn lanting_managed_is_one_true_or_not_set() {
        for on in ["1", "true", "TRUE", " True "] {
            assert!(managed_flag(on).expect(on), "{on}");
        }
        for off in ["", " ", "0", "false", "False"] {
            assert!(!managed_flag(off).expect(off), "{off:?}");
        }
        for wrong in ["yes", "2", "on", "managed"] {
            assert!(managed_flag(wrong).is_err(), "{wrong}");
        }
    }

    #[test]
    fn the_environment_the_gateway_writes_is_read() {
        let m = Managed::from_vars(vars(&[
            ("LANTING_MANAGED", "1"),
            ("LANTING_CHANNEL_ID", "telegram"),
            ("LANTING_ACCOUNT_ID", "sales"),
            ("LANTING_GATEWAY_SOCKET", "/run/lanting/channel.sock"),
            ("LANTING_GATEWAY", "ws://127.0.0.1:8100"),
            ("LANTING_ADAPTER_TOKEN", ADAPTER_TOKEN),
            (
                "STATE_DIRECTORY",
                "/var/lib/lanting-channel-telegram/sales:/other",
            ),
        ]))
        .expect("managed");
        assert_eq!(m.channel_id, "telegram");
        assert_eq!(m.account_id, "sales");
        assert_eq!(m.adapter_token, ADAPTER_TOKEN);
        assert_eq!(
            m.socket.as_deref(),
            Some(std::path::Path::new("/run/lanting/channel.sock"))
        );
        assert_eq!(m.bot_api, "https://api.telegram.org");
        assert_eq!(
            m.state_dir.as_deref(),
            Some(std::path::Path::new(
                "/var/lib/lanting-channel-telegram/sales"
            ))
        );
        assert!(!format!("{m:?}").contains(ADAPTER_TOKEN));

        // Run by hand, without the socket: over TCP.
        let m = Managed::from_vars(vars(&[
            ("LANTING_CHANNEL_ID", "telegram"),
            ("LANTING_ACCOUNT_ID", "sales"),
            ("LANTING_GATEWAY", "ws://127.0.0.1:8100"),
            ("LANTING_ADAPTER_TOKEN", ADAPTER_TOKEN),
            ("LANTING_TG_BOT_API", "http://127.0.0.1:8081/"),
        ]))
        .expect("managed over TCP");
        assert!(m.socket.is_none());
        assert_eq!(m.bot_api, "http://127.0.0.1:8081");

        for missing in [
            "LANTING_CHANNEL_ID",
            "LANTING_ACCOUNT_ID",
            "LANTING_ADAPTER_TOKEN",
        ] {
            let all = [
                ("LANTING_CHANNEL_ID", "telegram"),
                ("LANTING_ACCOUNT_ID", "sales"),
                ("LANTING_GATEWAY", "ws://127.0.0.1:8100"),
                ("LANTING_ADAPTER_TOKEN", ADAPTER_TOKEN),
            ];
            let some: Vec<(&str, &str)> =
                all.iter().copied().filter(|(k, _)| *k != missing).collect();
            let e = Managed::from_vars(vars(&some)).expect_err(missing);
            assert!(format!("{e:#}").contains(missing), "{e:#}");
        }
        let e = Managed::from_vars(vars(&[
            ("LANTING_CHANNEL_ID", "telegram"),
            ("LANTING_ACCOUNT_ID", "sales"),
            ("LANTING_ADAPTER_TOKEN", ADAPTER_TOKEN),
        ]))
        .expect_err("no gateway");
        assert!(!format!("{e:#}").contains(ADAPTER_TOKEN));
        assert!(
            Managed::from_vars(vars(&[
                ("LANTING_CHANNEL_ID", "telegram"),
                ("LANTING_ACCOUNT_ID", "sa|les"),
                ("LANTING_GATEWAY", "ws://h"),
                ("LANTING_ADAPTER_TOKEN", ADAPTER_TOKEN),
            ]))
            .is_err()
        );
        assert!(
            Managed::from_vars(vars(&[
                ("LANTING_CHANNEL_ID", "telegram"),
                ("LANTING_ACCOUNT_ID", "sales"),
                ("LANTING_GATEWAY", "ws://h"),
                ("LANTING_ADAPTER_TOKEN", ADAPTER_TOKEN),
                ("LANTING_TG_BOT_API", "http://tg.example.com"),
            ]))
            .is_err()
        );
    }

    #[test]
    fn the_wire_types_read_and_write_as_the_gateways() {
        let frame: ChannelFrame = serde_json::from_str(&format!(
            r#"{{"kind":"settings","account_id":"sales","revision":7,"settings":{{}},"secrets":{{"bot_token":"{GOOD}"}}}}"#
        ))
        .expect("settings");
        let ChannelFrame::Settings(settings) = &frame else {
            panic!("settings: {frame:?}");
        };
        assert_eq!(settings.revision, 7);
        assert_eq!(settings.secrets[BOT_TOKEN], GOOD);
        assert!(!format!("{frame:?}").contains(GOOD), "{frame:?}");

        let withheld: ChannelFrame = serde_json::from_str(
            r#"{"kind":"settings","account_id":"sales","revision":8,
                "withheld":"the connection is neither loopback nor TLS"}"#,
        )
        .expect("withheld");
        let ChannelFrame::Settings(withheld) = withheld else {
            panic!("settings");
        };
        assert!(withheld.secrets.is_empty() && withheld.withheld.is_some());

        let status = ChannelFrame::Status(ChannelStatus {
            account_id: "sales".into(),
            state: ChannelState::AuthFailed,
            error: Some("Telegram refused the bot token: Unauthorized".into()),
            revision: Some(7),
        });
        assert_eq!(
            serde_json::to_string(&status).expect("json"),
            r#"{"kind":"status","account_id":"sales","state":"auth_failed","error":"Telegram refused the bot token: Unauthorized","revision":7}"#
        );
        let connected = serde_json::to_string(&ChannelFrame::Status(ChannelStatus {
            account_id: "sales".into(),
            state: ChannelState::Connected,
            error: None,
            revision: Some(7),
        }))
        .expect("json");
        assert_eq!(
            connected,
            r#"{"kind":"status","account_id":"sales","state":"connected","revision":7}"#
        );
        assert_eq!(CAPABILITIES, r#"{"managed":1}"#);
        let caps: serde_json::Value = serde_json::from_str(CAPABILITIES).expect("json");
        assert_eq!(caps["managed"], 1);
    }

    #[test]
    fn newer_settings_are_run_and_older_or_the_same_skipped() {
        let at = |revision: u64, token: Option<&str>| ChannelSettings {
            account_id: "sales".into(),
            revision,
            settings: serde_json::Map::new(),
            secrets: token
                .map(|t| [(BOT_TOKEN.to_string(), t.to_string())].into())
                .unwrap_or_default(),
            withheld: token.is_none().then(|| "not loopback".to_string()),
        };
        assert!(newer(None, &at(7, Some(GOOD))));
        assert!(newer(Some(&at(7, Some(GOOD))), &at(9, Some(GOOD))));
        assert!(!newer(Some(&at(9, Some(GOOD))), &at(7, Some(OTHER))));
        assert!(!newer(Some(&at(7, Some(GOOD))), &at(7, Some(GOOD))));
        // Withheld from one session, sent to the next.
        assert!(newer(Some(&at(7, None)), &at(7, Some(GOOD))));
    }

    #[test]
    fn errors_for_the_gateway_hold_no_token() {
        let said = format!(
            "error sending request for url (https://api.telegram.org/bot{GOOD}/getMe): timed \
             out\nand more"
        );
        let shown = clean(&said, &[GOOD]);
        assert!(
            !shown.contains(GOOD) && !shown.contains("AAHdqTcv"),
            "{shown}"
        );
        assert!(!shown.contains('\n'), "{shown}");
        // Cut short, the rest of the token alone.
        let rest = GOOD.split_once(':').expect("colon").1;
        assert!(!clean(&format!("x {rest} y"), &[GOOD]).contains(rest));
        // A token not known here, as Telegram's look.
        let shown = clean(&format!("bot{OTHER}/getMe failed"), &[]);
        assert_eq!(shown, "bot[secret]/getMe failed");
        // What is not a token stays.
        assert_eq!(
            clean("at 12:30 the port 443:refused", &[]),
            "at 12:30 the port 443:refused"
        );
        assert_eq!(clean(&"é".repeat(600), &[]).chars().count(), ERROR_CHARS);
    }

    /// A Bot API on loopback that takes `GOOD`, `SAME` and `OTHER` and
    /// refuses any other token, and notes each request as `<token>
    /// <method>`, a poll of updates also as `<token> getUpdates@<offset>`.
    /// `GOOD`'s bot has one update, 50, which says nothing.
    struct MockTelegram {
        url: String,
        asked: Arc<std::sync::Mutex<Vec<String>>>,
    }

    impl MockTelegram {
        async fn start() -> Self {
            use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind");
            let url = format!("http://{}", listener.local_addr().expect("addr"));
            let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
            let noted = Arc::clone(&asked);
            tokio::spawn(async move {
                loop {
                    let Ok((mut stream, _)) = listener.accept().await else {
                        return;
                    };
                    let noted = Arc::clone(&noted);
                    tokio::spawn(async move {
                        let mut buf = Vec::new();
                        let mut chunk = [0u8; 4096];
                        let head_end = loop {
                            let Ok(n) = stream.read(&mut chunk).await else {
                                return;
                            };
                            if n == 0 {
                                return;
                            }
                            buf.extend_from_slice(&chunk[..n]);
                            if let Some(at) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                break at + 4;
                            }
                        };
                        let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
                        let length = head
                            .lines()
                            .find_map(|l| {
                                let (name, value) = l.split_once(':')?;
                                name.eq_ignore_ascii_case("content-length")
                                    .then(|| value.trim().parse::<usize>().ok())
                                    .flatten()
                            })
                            .unwrap_or(0);
                        while buf.len() < head_end + length {
                            let Ok(n) = stream.read(&mut chunk).await else {
                                return;
                            };
                            if n == 0 {
                                break;
                            }
                            buf.extend_from_slice(&chunk[..n]);
                        }
                        let target = head.split_whitespace().nth(1).unwrap_or_default();
                        let (path, query) = target.split_once('?').unwrap_or((target, ""));
                        let offset: i64 = query
                            .split('&')
                            .find_map(|pair| pair.strip_prefix("offset="))
                            .and_then(|o| o.parse().ok())
                            .unwrap_or(0);
                        let (token, method) = path
                            .strip_prefix("/bot")
                            .and_then(|p| p.split_once('/'))
                            .unwrap_or(("", ""));
                        {
                            let mut noted = noted.lock().expect("lock");
                            noted.push(format!("{token} {method}"));
                            if method == "getUpdates" {
                                noted.push(format!("{token} getUpdates@{offset}"));
                            }
                        }
                        let (status, body) = Self::answer(token, method, offset).await;
                        let answer = format!(
                            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\n\
                             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = stream.write_all(answer.as_bytes()).await;
                        let _ = stream.shutdown().await;
                    });
                }
            });
            Self { url, asked }
        }

        /// The status and body a request `method` with `token` gets.
        async fn answer(token: &str, method: &str, offset: i64) -> (&'static str, String) {
            if ![GOOD, SAME, OTHER].contains(&token) {
                return (
                    "401 Unauthorized",
                    r#"{"ok":false,"error_code":401,"description":"Unauthorized"}"#.to_string(),
                );
            }
            let id = token.split(':').next().unwrap_or_default();
            let result = match method {
                "getMe" => format!(
                    r#"{{"id":{id},"is_bot":true,"first_name":"Acme","username":"acme_bot","can_read_all_group_messages":false}}"#
                ),
                "getUpdates" => {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    if id == "123456" && offset <= 50 {
                        r#"[{"update_id":50}]"#.to_string()
                    } else {
                        "[]".to_string()
                    }
                }
                "sendMessage" => {
                    r#"{"message_id":5,"date":0,"chat":{"id":42,"type":"private"}}"#.to_string()
                }
                _ => "true".to_string(),
            };
            ("200 OK", format!(r#"{{"ok":true,"result":{result}}}"#))
        }

        fn asked(&self) -> Vec<String> {
            self.asked.lock().expect("lock").clone()
        }

        /// Wait until a request `<token> <method>` was made.
        async fn wait_for(&self, token: &str, method: &str) {
            let wanted = format!("{token} {method}");
            tokio::time::timeout(Duration::from_secs(10), async {
                while !self.asked().contains(&wanted) {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("no {method} with the token; asked: {:?}", self.asked()));
        }
    }

    type GatewaySide<S> = tokio_tungstenite::WebSocketStream<S>;

    async fn send<S: AsyncRead + AsyncWrite + Unpin>(
        ws: &mut GatewaySide<S>,
        frame: &ChannelFrame,
    ) {
        use futures_util::SinkExt as _;
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(frame).expect("json").into(),
        ))
        .await
        .expect("send");
    }

    /// The next status the adapter sends, as written, and as read.
    async fn next_status<S: AsyncRead + AsyncWrite + Unpin>(
        ws: &mut GatewaySide<S>,
    ) -> (String, ChannelStatus) {
        use futures_util::StreamExt as _;
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let msg = ws.next().await.expect("open").expect("frame");
                let tokio_tungstenite::tungstenite::Message::Text(text) = msg else {
                    continue;
                };
                let text = text.to_string();
                if let Ok(ChannelFrame::Status(status)) = serde_json::from_str(&text) {
                    return (text, status);
                }
            }
        })
        .await
        .expect("a status in time")
    }

    fn settings(revision: u64, token: Option<&str>) -> ChannelFrame {
        ChannelFrame::Settings(ChannelSettings {
            account_id: "sales".into(),
            revision,
            settings: serde_json::Map::new(),
            secrets: token
                .map(|t| [(BOT_TOKEN.to_string(), t.to_string())].into())
                .unwrap_or_default(),
            withheld: token
                .is_none()
                .then(|| "the connection is neither loopback nor TLS".to_string()),
        })
    }

    fn managed(telegram: &MockTelegram, socket: Option<PathBuf>, gateway: &str) -> Managed {
        Managed {
            channel_id: "telegram".into(),
            account_id: "sales".into(),
            adapter_token: ADAPTER_TOKEN.into(),
            socket,
            gateway: Some(gateway.into()),
            bot_api: telegram.url.clone(),
            state_dir: None,
        }
    }

    /// Where the gateway runs the adapter: over its socket, the gateway's
    /// TCP address given too but not used.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_mock_gateway_over_its_socket_drives_the_bot() {
        let telegram = MockTelegram::start().await;
        let dir = std::env::temp_dir().join(format!("lanting-tg-managed-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("dir");
        let socket = dir.join("channel.sock");
        let listener = tokio::net::UnixListener::bind(&socket).expect("bind");
        let adapter = tokio::spawn(run(
            managed(&telegram, Some(socket), "ws://127.0.0.1:9"),
            None,
        ));
        let (stream, _) = tokio::time::timeout(Duration::from_secs(10), listener.accept())
            .await
            .expect("the adapter connects in time")
            .expect("accept");
        drive(stream, &telegram).await;
        adapter.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Run by hand where the gateway runs none: over TCP.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_mock_gateway_over_tcp_drives_the_bot() {
        let telegram = MockTelegram::start().await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let url = format!("ws://{}", listener.local_addr().expect("addr"));
        let adapter = tokio::spawn(run(managed(&telegram, None, &url), None));
        let (stream, _) = tokio::time::timeout(Duration::from_secs(10), listener.accept())
            .await
            .expect("the adapter connects in time")
            .expect("accept");
        drive(stream, &telegram).await;
        adapter.abort();
    }

    /// As the gateway, over `stream` the adapter connected with: settings,
    /// then the bot started; newer ones, in place; and statuses that hold no
    /// secret.
    // The upgrade's callback answers as tungstenite has it.
    #[allow(clippy::too_many_lines, clippy::result_large_err)]
    async fn drive<S: AsyncRead + AsyncWrite + Unpin>(stream: S, telegram: &MockTelegram) {
        let upgrade = Arc::new(std::sync::Mutex::new((String::new(), String::new())));
        let seen = Arc::clone(&upgrade);
        let mut ws = tokio_tungstenite::accept_hdr_async(
            stream,
            move |req: &tokio_tungstenite::tungstenite::handshake::server::Request,
                  resp: tokio_tungstenite::tungstenite::handshake::server::Response| {
                let token = req
                    .headers()
                    .get("X-Adapter-Token")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .to_string();
                *seen.lock().expect("lock") = (req.uri().to_string(), token);
                Ok(resp)
            },
        )
        .await
        .expect("upgrade");
        let (uri, token) = upgrade.lock().expect("lock").clone();
        assert!(uri.starts_with("/api/v1/channel?"), "{uri}");
        for part in [
            "channel=telegram",
            "account=sales",
            "writing=true",
            "managed=true",
        ] {
            assert!(uri.contains(part), "{uri}");
        }
        assert_eq!(token, ADAPTER_TOKEN);

        // Nothing is asked of Telegram before the settings.
        send(
            &mut ws,
            &ChannelFrame::Commands(crate::types::ChannelCommands {
                account_id: "sales".into(),
                commands: vec![crate::types::ChannelCommand {
                    name: "help".into(),
                    description: "what the bot does".into(),
                }],
                groups: true,
            }),
        )
        .await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(telegram.asked().is_empty(), "{:?}", telegram.asked());

        let mut written = Vec::new();
        send(&mut ws, &settings(7, Some(GOOD))).await;
        let (text, status) = next_status(&mut ws).await;
        written.push(text);
        assert_eq!(
            (status.state, status.revision),
            (ChannelState::Connecting, Some(7))
        );
        let (text, status) = next_status(&mut ws).await;
        written.push(text);
        assert_eq!(
            (status.state, status.revision, status.error),
            (ChannelState::Connected, Some(7), None)
        );
        assert_eq!(status.account_id, "sales");
        telegram.wait_for(GOOD, "getMe").await;
        telegram.wait_for(GOOD, "setMyCommands").await;
        telegram.wait_for(GOOD, "getUpdates@0").await;
        // Update 50 read, the poll goes on after it.
        telegram.wait_for(GOOD, "getUpdates@51").await;

        // The same settings, as a session opens again: told how it is.
        send(&mut ws, &settings(7, Some(GOOD))).await;
        let (text, status) = next_status(&mut ws).await;
        written.push(text);
        assert_eq!(
            (status.state, status.revision),
            (ChannelState::Connected, Some(7))
        );

        // A new token of the same bot: its polls go on after what the last
        // token read, so update 50 is not passed on again.
        send(&mut ws, &settings(8, Some(SAME))).await;
        let (text, status) = next_status(&mut ws).await;
        written.push(text);
        assert_eq!(
            (status.state, status.revision),
            (ChannelState::Connecting, Some(8))
        );
        let (text, status) = next_status(&mut ws).await;
        written.push(text);
        assert_eq!(
            (status.state, status.revision),
            (ChannelState::Connected, Some(8))
        );
        telegram.wait_for(SAME, "getUpdates").await;
        assert!(
            !telegram.asked().iter().any(|a| a.starts_with(SAME)
                && a.contains("getUpdates@")
                && !a.ends_with("getUpdates@51")),
            "{:?}",
            telegram.asked()
        );

        // A newer token Telegram refuses: said, without it.
        send(&mut ws, &settings(9, Some(BAD))).await;
        let (text, status) = next_status(&mut ws).await;
        written.push(text);
        assert_eq!(
            (status.state, status.revision),
            (ChannelState::Connecting, Some(9))
        );
        let (text, status) = next_status(&mut ws).await;
        written.push(text);
        assert_eq!(
            (status.state, status.revision),
            (ChannelState::AuthFailed, Some(9))
        );
        let error = status.error.expect("an error");
        assert!(error.contains("Unauthorized"), "{error}");
        telegram.wait_for(BAD, "getMe").await;

        // A reply while the bot is not connected waits for it.
        send(
            &mut ws,
            &ChannelFrame::Outbound(crate::types::ChannelOutbound {
                seq: 1,
                account_id: "sales".into(),
                to: "tg:42".into(),
                in_reply_to: None,
                content: crate::types::ChannelMessageContent::Text {
                    text: "hello".into(),
                },
                buttons: Vec::new(),
                poll: None,
                partial: false,
                reply: None,
            }),
        )
        .await;
        // Older settings are not run.
        send(&mut ws, &settings(8, Some(GOOD))).await;
        let (text, status) = next_status(&mut ws).await;
        written.push(text);
        assert_eq!(
            (status.state, status.revision),
            (ChannelState::AuthFailed, Some(9))
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            !telegram.asked().iter().any(|a| a.ends_with("sendMessage")),
            "{:?}",
            telegram.asked()
        );
        // The polls of the bot before have stopped.
        let polls = |asked: &[String]| {
            asked
                .iter()
                .filter(|a| {
                    (a.starts_with(GOOD) || a.starts_with(SAME)) && a.ends_with("getUpdates")
                })
                .count()
        };
        let before = polls(&telegram.asked());
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert_eq!(polls(&telegram.asked()), before);

        // Another bot's token: in place, the reply held goes with it.
        send(&mut ws, &settings(10, Some(OTHER))).await;
        let (text, status) = next_status(&mut ws).await;
        written.push(text);
        assert_eq!(
            (status.state, status.revision),
            (ChannelState::Connecting, Some(10))
        );
        let (text, status) = next_status(&mut ws).await;
        written.push(text);
        assert_eq!(
            (status.state, status.revision),
            (ChannelState::Connected, Some(10))
        );
        telegram.wait_for(OTHER, "sendMessage").await;
        telegram.wait_for(OTHER, "setMyCommands").await;
        // Another bot's updates are read from the first.
        telegram.wait_for(OTHER, "getUpdates@0").await;

        // The token withheld: failed, saying why.
        send(&mut ws, &settings(11, None)).await;
        let (text, status) = next_status(&mut ws).await;
        written.push(text);
        assert_eq!(
            (status.state, status.revision),
            (ChannelState::Failed, Some(11))
        );
        let error = status.error.expect("an error");
        assert!(error.contains("neither loopback nor TLS"), "{error}");

        for text in &written {
            for secret in [GOOD, SAME, OTHER, BAD, ADAPTER_TOKEN] {
                assert!(!text.contains(secret), "{text}");
                let rest = secret.split_once(':').map_or(secret, |(_, rest)| rest);
                assert!(!text.contains(rest), "{text}");
            }
        }
    }
}
