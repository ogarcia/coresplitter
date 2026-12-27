//! What the panel reads: the core's view of the radio and its clients,
//! asked to the core itself; and the contacts, channels, messages and
//! client identities the database keeps, read from it.

use std::convert::Infallible;
use std::time::Duration;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use futures::Stream;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::oneshot;
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

use super::AppState;
use crate::activity;
use crate::core::{self, CliAnswer, Command, CommandError, RadioState};
use crate::protocol::decode::{DecodedValue, decode_command_payload, decode_response_payload};
use crate::protocol::info::{self, Battery, DeviceInfo, SelfInfo};
use crate::traffic;

/// How long the core may take to answer before the panel gives up.
const CORE_TIMEOUT: Duration = Duration::from_secs(5);

/// Messages a page has when none is asked for, and the most it may have.
const PAGE: u32 = 50;
const PAGE_MAX: u32 = 500;

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(version))
        .routes(routes!(radio))
        .routes(routes!(clients))
        .routes(routes!(contacts))
        .routes(routes!(channels))
        .routes(routes!(messages))
        .routes(routes!(events))
        .routes(routes!(resync))
        .routes(routes!(set_time))
        .routes(routes!(reboot))
        .routes(routes!(advert))
        .routes(routes!(cli))
        .routes(routes!(radio_share))
        .routes(routes!(remove_contact))
        .routes(routes!(reset_path))
        .routes(routes!(contact_share))
        .routes(routes!(database))
        .routes(routes!(vacuum))
        .routes(routes!(backup))
        .routes(routes!(delete_messages))
        .routes(routes!(forget_client))
        .routes(routes!(frames))
        .routes(routes!(frame))
        .routes(routes!(stats))
        .routes(routes!(history))
        .routes(routes!(history_csv))
        .routes(routes!(health))
        .routes(routes!(activity))
        .routes(routes!(mqtt))
}

/// Why a request failed.
#[derive(Debug, Clone, Copy, Serialize, ToSchema)]
#[serde(tag = "error", rename_all = "snake_case")]
pub enum ApiError {
    /// The token is missing or wrong.
    Unauthorized,
    /// The core did not answer in time.
    CoreUnavailable,
    /// The database could not be read or changed.
    Database,
    /// No such frame in the log: never, or gone from it.
    UnknownFrame,
    /// A filter that makes no sense: a direction, code or party unknown.
    BadFilter,
    /// A history's step is a whole number of hours, its offset within
    /// 14 hours, and it spans 2000 steps at most.
    BadSpan,
    /// There is no radio session to do it in.
    RadioDown,
    /// A contact is given by its public key, 64 hex digits.
    BadKey,
    /// No such contact in the cache.
    UnknownContact,
    /// No such app identity, by port and name.
    UnknownClient,
    /// The radio has not said yet who it is.
    NoSelfInfo,
    /// A console line is some text, on one line, of 160 bytes at most.
    BadLine,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match self {
            ApiError::Unauthorized => StatusCode::UNAUTHORIZED,
            ApiError::CoreUnavailable => StatusCode::SERVICE_UNAVAILABLE,
            ApiError::Database => StatusCode::INTERNAL_SERVER_ERROR,
            ApiError::UnknownFrame
            | ApiError::UnknownContact
            | ApiError::UnknownClient
            | ApiError::NoSelfInfo => StatusCode::NOT_FOUND,
            ApiError::BadFilter | ApiError::BadSpan | ApiError::BadKey | ApiError::BadLine => {
                StatusCode::BAD_REQUEST
            }
            ApiError::RadioDown => StatusCode::CONFLICT,
        };
        (status, Json(self)).into_response()
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        tracing::warn!(error = format_args!("{e:#}"), "panel: database read failed");
        ApiError::Database
    }
}

/// Ask the core something and wait for its answer.
async fn ask<T>(
    state: &AppState,
    query: impl FnOnce(oneshot::Sender<T>) -> core::Query,
) -> Result<T, ApiError> {
    let (tx, rx) = oneshot::channel();
    state
        .queries
        .send(query(tx))
        .map_err(|_| ApiError::CoreUnavailable)?;
    match tokio::time::timeout(CORE_TIMEOUT, rx).await {
        Ok(Ok(answer)) => Ok(answer),
        _ => Err(ApiError::CoreUnavailable),
    }
}

// --- Version ---

#[derive(Serialize, ToSchema)]
pub struct Version {
    /// The release number, or `dev` for a local build.
    version: &'static str,
    /// The commit built, short; a `+` after it means changes not committed.
    commit: Option<&'static str>,
}

/// What is answering.
#[utoipa::path(get, path = "/version", tag = "meta",
    responses((status = 200, body = Version)))]
async fn version() -> Json<Version> {
    Json(Version {
        version: crate::cli::VERSION,
        commit: crate::cli::COMMIT,
    })
}

// --- Radio ---

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RadioStateDto {
    /// Trying to connect.
    Connecting,
    /// Connected, reading its contacts and channels.
    Syncing,
    /// Connected and read: apps are served.
    Up,
    /// Lost or never reached; waiting to try again.
    Waiting,
}

impl From<RadioState> for RadioStateDto {
    fn from(state: RadioState) -> Self {
        match state {
            RadioState::Connecting => Self::Connecting,
            RadioState::Syncing => Self::Syncing,
            RadioState::Up => Self::Up,
            RadioState::Waiting => Self::Waiting,
        }
    }
}

#[derive(Serialize, ToSchema)]
pub struct Radio {
    /// How it is reached: `serial <path>`, `ble <address>` or
    /// `tcp <host>:<port>`.
    backend: String,
    #[schema(inline)]
    state: RadioStateDto,
    /// Why the last attempt failed, while waiting to try again.
    last_error: Option<String>,
    /// Unix time of the next attempt, while waiting.
    next_attempt: Option<i64>,
    /// Unix time the current session came up at.
    up_since: Option<i64>,
    /// Times the radio was lost since the splitter started.
    losses: u32,
    /// What it says of itself and how it is set (SELF_INFO), once read.
    #[serde(rename = "self")]
    self_info: Option<SelfInfo>,
    /// What it is (DEVICE_INFO), once read.
    device: Option<DeviceInfo>,
    /// Its battery and storage as last read.
    battery: Option<BatteryReading>,
    /// Its clock as last read: on connecting, every two minutes and after
    /// it is set.
    clock: Option<RadioClock>,
    /// How it takes new contacts, and its room for them.
    contacts: RadioContacts,
    queue: RadioQueue,
}

#[derive(Serialize, ToSchema)]
pub struct RadioContacts {
    /// The contacts it holds, as read when it connected and kept since by
    /// what it tells; `null` before that read.
    on_radio: Option<usize>,
    /// How it adds the nodes it hears (AUTOADD_CONFIG), once read; `null`
    /// too on a firmware without it, see `autoadd_unknown`.
    autoadd: Option<Autoadd>,
    /// The firmware does not say how it adds them: one from before the
    /// setting, which never drops a contact to make room.
    autoadd_unknown: bool,
    /// Full: it said so (CONTACTS_FULL) and has not had room since.
    full: Option<ContactsFull>,
    /// The contacts it dropped to make room for new ones, the last day's,
    /// oldest first.
    replaced: Vec<ContactReplaced>,
}

#[derive(Serialize, ToSchema)]
pub struct Autoadd {
    /// When full, a new node takes the place of the contact changed
    /// longest ago, never a favourite.
    overwrite_oldest: bool,
    /// With contacts added by hand, the kinds still added by themselves.
    chat: bool,
    repeater: bool,
    room: bool,
    sensor: bool,
    /// A node is added only if heard over fewer hops than this; 0 for any.
    max_hops: u8,
}

#[derive(Serialize, ToSchema)]
pub struct ContactsFull {
    /// Unix time it first said so.
    since: i64,
    /// The new nodes it left out since.
    left_out: usize,
}

#[derive(Serialize, ToSchema)]
pub struct ContactReplaced {
    /// Unix time it was dropped.
    at: i64,
    /// Its public key, in hex.
    public_key: String,
}

#[derive(Serialize, ToSchema)]
pub struct RadioClock {
    /// The splitter's unix time when it was read.
    at: i64,
    /// The radio's unix time then.
    time: u32,
    /// How far the radio is ahead of the splitter, in seconds; behind if
    /// negative.
    ahead: i64,
}

#[derive(Serialize, ToSchema)]
pub struct BatteryReading {
    /// Unix time it was read at.
    at: i64,
    #[serde(flatten)]
    battery: Battery,
}

#[derive(Serialize, ToSchema)]
pub struct RadioQueue {
    /// The command the radio is answering now, as the protocol names it.
    in_flight: Option<String>,
    /// Commands waiting their turn: the apps' and the splitter's own.
    waiting: usize,
}

/// The physical radio, as the splitter sees it.
#[utoipa::path(get, path = "/radio", tag = "radio",
    responses((status = 200, body = Radio), (status = 503, body = ApiError)))]
async fn radio(State(state): State<AppState>) -> Result<Json<Radio>, ApiError> {
    let view = ask(&state, core::Query::Radio).await?;
    Ok(Json(Radio {
        backend: view.backend,
        state: view.state.into(),
        last_error: view.last_error,
        next_attempt: view.next_attempt,
        up_since: view.up_since,
        losses: view.losses,
        self_info: view.self_info,
        device: view.device_info,
        battery: view
            .battery
            .map(|(at, battery)| BatteryReading { at, battery }),
        clock: view.clock.map(|(at, time)| RadioClock {
            at,
            time,
            ahead: i64::from(time) - at,
        }),
        contacts: RadioContacts {
            on_radio: view.room.held.as_ref().map(std::collections::HashSet::len),
            autoadd: view.room.autoadd.map(|(flags, max_hops)| Autoadd {
                overwrite_oldest: flags & 0x01 != 0,
                chat: flags & 0x02 != 0,
                repeater: flags & 0x04 != 0,
                room: flags & 0x08 != 0,
                sensor: flags & 0x10 != 0,
                max_hops,
            }),
            autoadd_unknown: view.room.no_autoadd,
            full: view.room.full.map(|(since, out)| ContactsFull {
                since,
                left_out: out.len(),
            }),
            replaced: view
                .room
                .replaced
                .iter()
                .map(|(at, key)| ContactReplaced {
                    at: *at,
                    public_key: hex::encode(key),
                })
                .collect(),
        },
        queue: RadioQueue {
            in_flight: view.in_flight,
            waiting: view.waiting,
        },
    }))
}

// --- Clients ---

#[derive(Serialize, ToSchema)]
pub struct Client {
    /// The frontend port it connects to.
    port: u16,
    /// The name it gives in APP_START: with the port, its identity.
    app: String,
    /// Whether the splitter listens on its port (it may remember ports it
    /// no longer listens on).
    listening: bool,
    /// The last message it saw.
    last_seen_id: i64,
    /// Unix time it last connected at.
    last_connected_at: i64,
    /// Messages it will get the next time it connects; while connected,
    /// those still to be served to it.
    missed: i64,
    /// Its connections right now.
    connections: Vec<Connection>,
}

#[derive(Serialize, ToSchema)]
pub struct Connection {
    id: u64,
    /// Where it connects from.
    peer: String,
    /// Unix time it connected at.
    connected_at: i64,
}

#[derive(Serialize, ToSchema)]
pub struct Clients {
    /// The frontend ports the splitter listens on.
    ports: Vec<u16>,
    /// Every app identity known, remembered or connected.
    apps: Vec<Client>,
    /// Connections that have not said who they are yet (no APP_START).
    anonymous: Vec<AnonymousConnection>,
}

#[derive(Serialize, ToSchema)]
pub struct AnonymousConnection {
    id: u64,
    port: u16,
    peer: String,
    connected_at: i64,
}

/// The apps: every identity (port and name) the database remembers or
/// that is connected, with its connections right now.
#[utoipa::path(get, path = "/clients", tag = "clients",
    responses((status = 200, body = Clients), (status = 503, body = ApiError)))]
async fn clients(State(state): State<AppState>) -> Result<Json<Clients>, ApiError> {
    let connections = ask(&state, core::Query::Connections).await?;
    let known = state.state.known_clients().await?;

    let mut ids: Vec<(u16, String)> = known
        .iter()
        .filter_map(|k| Some((u16::try_from(k.port).ok()?, k.app_name.clone())))
        .collect();
    ids.extend(
        connections
            .iter()
            .filter_map(|c| Some((c.port, c.app.clone()?))),
    );
    ids.sort();
    ids.dedup();

    let apps = ids
        .into_iter()
        .map(|(port, app)| {
            let kept = known
                .iter()
                .find(|k| k.port == i64::from(port) && k.app_name == app);
            let live: Vec<_> = connections
                .iter()
                .filter(|c| c.port == port && c.app.as_deref() == Some(app.as_str()))
                .collect();
            let missed = if live.is_empty() {
                kept.map_or(0, |k| k.missed)
            } else {
                live.iter().map(|c| c.missed as i64).sum()
            };
            Client {
                port,
                listening: state.ports.contains(&port),
                last_seen_id: kept.map_or(0, |k| k.last_seen_id),
                last_connected_at: kept
                    .map(|k| k.last_connected_at)
                    .or_else(|| live.iter().map(|c| c.connected_at).max())
                    .unwrap_or(0),
                missed,
                connections: live
                    .iter()
                    .map(|c| Connection {
                        id: c.id,
                        peer: c.peer.to_string(),
                        connected_at: c.connected_at,
                    })
                    .collect(),
                app,
            }
        })
        .collect();

    Ok(Json(Clients {
        ports: state.ports.to_vec(),
        apps,
        anonymous: connections
            .iter()
            .filter(|c| c.app.is_none())
            .map(|c| AnonymousConnection {
                id: c.id,
                port: c.port,
                peer: c.peer.to_string(),
                connected_at: c.connected_at,
            })
            .collect(),
    }))
}

// --- Contacts ---

#[derive(Serialize, ToSchema)]
pub struct ContactDto {
    /// Its public key, in hex: who it is on the mesh.
    public_key: String,
    name: String,
    /// What it advertises itself as: `chat`, `repeater`, `room`,
    /// `sensor`.
    node_type: String,
    /// Marked as a favourite in the radio.
    favourite: bool,
    /// Hops of the path the radio keeps to it; `null` when it floods.
    hops: Option<u8>,
    /// That path, each hop as its hash in hex.
    path: Vec<String>,
    /// Unix time of its last advert, by its own clock.
    last_advert: Option<i64>,
    lat: Option<f64>,
    lon: Option<f64>,
    /// Unix time the radio last listed it, by the splitter's clock.
    seen_at: Option<i64>,
}

/// The contacts the radio keeps, as the splitter cached them, by name.
#[utoipa::path(get, path = "/contacts", tag = "contacts",
    responses((status = 200, body = [ContactDto]), (status = 500, body = ApiError)))]
async fn contacts(State(state): State<AppState>) -> Result<Json<Vec<ContactDto>>, ApiError> {
    let rows = state.state.panel_contacts().await?;
    Ok(Json(
        rows.into_iter()
            .map(|c| {
                let parsed = c.raw.as_deref().and_then(info::Contact::parse);
                ContactDto {
                    public_key: hex::encode(&c.public_key),
                    node_type: parsed.as_ref().map_or_else(
                        || info::node_type(c.contact_type as u8).to_owned(),
                        |p| p.node_type.clone(),
                    ),
                    favourite: parsed.as_ref().is_some_and(|p| p.favourite),
                    hops: parsed.as_ref().and_then(|p| p.hops),
                    path: parsed.map(|p| p.path).unwrap_or_default(),
                    last_advert: c.last_advert.filter(|&t| t != 0),
                    lat: c.lat,
                    lon: c.lon,
                    seen_at: c.seen_at,
                    name: c.name,
                }
            })
            .collect(),
    ))
}

// --- Channels ---

#[derive(Serialize, ToSchema)]
pub struct ChannelDto {
    index: i64,
    name: String,
    /// Whether its key is the well known one of the public channel:
    /// anybody reads it. The key itself is never told.
    public: bool,
    /// A hashtag channel: its key comes from its name, which the radio
    /// keeps without the `#`.
    hashtag: bool,
}

/// The secret the apps give a `#name` channel: the start of the SHA-256
/// of its name, `#` and all. The radio keeps the name without it.
fn hashtag_secret(name: &str) -> [u8; 16] {
    use sha2::{Digest, Sha256};
    let bare = name.trim();
    let bare = bare.strip_prefix('#').unwrap_or(bare);
    let digest = Sha256::digest(format!("#{bare}").as_bytes());
    let mut secret = [0; 16];
    secret.copy_from_slice(&digest[..16]);
    secret
}

/// The channels the radio keeps, as the splitter cached them.
#[utoipa::path(get, path = "/channels", tag = "channels",
    responses((status = 200, body = [ChannelDto]), (status = 500, body = ApiError)))]
async fn channels(State(state): State<AppState>) -> Result<Json<Vec<ChannelDto>>, ApiError> {
    let rows = state.state.get_channels().await?;
    Ok(Json(
        rows.into_iter()
            // A slot with neither name nor key is an empty one.
            .filter(|c| !c.name.is_empty())
            .map(|c| {
                // The cache keeps its 16-byte secret alone.
                ChannelDto {
                    index: c.idx,
                    public: c.config.as_deref() == Some(&info::PUBLIC_CHANNEL_KEY[..]),
                    hashtag: c.config.as_deref() == Some(&hashtag_secret(&c.name)[..]),
                    name: c.name,
                }
            })
            .collect(),
    ))
}

// --- Messages ---

#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct Page {
    /// Only messages older than this id: the `id` of the last one of the
    /// previous page.
    before: Option<i64>,
    /// How many, 50 if not given, 500 at most.
    limit: Option<u32>,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum MessageKind {
    /// To the radio alone, from a contact.
    Contact,
    /// On a channel.
    Channel,
}

#[derive(Serialize, ToSchema)]
pub struct Message {
    id: i64,
    #[schema(inline)]
    kind: MessageKind,
    /// Unix time the splitter got it at.
    received_at: i64,
    /// Unix time it was sent at, by the sender's clock.
    sent_at: i64,
    /// The first bytes of the sender's public key, in hex, as MeshCore
    /// names it in a message; `null` on a channel, where only its name
    /// travels, in the text.
    from_key: Option<String>,
    /// On a channel, its index.
    channel: Option<i64>,
    /// On a channel, the sender's name as the text starts with it.
    sender: Option<String>,
    text: String,
    /// For a direct message an app sent through the splitter, the first
    /// bytes of its recipient's key, in hex; its `from_key` is then the
    /// radio's own. `null` otherwise, and for those kept by a splitter older
    /// than this field.
    to_key: Option<String>,
    /// The port and name of the app that sent it through the splitter;
    /// `null` if it came from the mesh.
    sent_by_port: Option<u16>,
    sent_by_app: Option<String>,
}

/// A channel message's text is `name: text`; split it if it is.
fn sender_of(text: &str) -> (Option<String>, String) {
    match text.split_once(": ") {
        Some((name, rest)) if !name.is_empty() && name.len() <= 32 => {
            (Some(name.to_owned()), rest.to_owned())
        }
        _ => (None, text.to_owned()),
    }
}

/// The text messages the splitter keeps for the apps that were away,
/// newest first.
#[utoipa::path(get, path = "/messages", tag = "messages", params(Page),
    responses((status = 200, body = [Message]), (status = 500, body = ApiError)))]
async fn messages(
    State(state): State<AppState>,
    Query(page): Query<Page>,
) -> Result<Json<Vec<Message>>, ApiError> {
    let limit = page.limit.unwrap_or(PAGE).clamp(1, PAGE_MAX);
    let rows = state.state.recent_messages(page.before, limit).await?;
    Ok(Json(
        rows.into_iter()
            .map(|m| {
                let channel = m.msg_type == "channel";
                let (sender, text) = if channel {
                    sender_of(&m.text)
                } else {
                    (None, m.text)
                };
                Message {
                    id: m.id,
                    kind: if channel {
                        MessageKind::Channel
                    } else {
                        MessageKind::Contact
                    },
                    received_at: m.received_at,
                    sent_at: m.timestamp,
                    from_key: m.from_key.filter(|_| !channel).map(hex::encode),
                    channel: m.channel_idx,
                    sender,
                    text,
                    to_key: m.to_key.filter(|_| !channel).map(hex::encode),
                    sent_by_port: m.origin_port.map(|p| p as u16),
                    sent_by_app: m.origin_app,
                }
            })
            .collect(),
    ))
}

// --- Events ---

/// What changed, as the stream names it: ask again for what it names.
fn sse_event(event: core::Event) -> SseEvent {
    match event {
        core::Event::Radio => SseEvent::default().event("radio").data("{}"),
        core::Event::Clients => SseEvent::default().event("clients").data("{}"),
        core::Event::Contacts => SseEvent::default().event("contacts").data("{}"),
        core::Event::Channels => SseEvent::default().event("channels").data("{}"),
        core::Event::Message(id) => SseEvent::default()
            .event("message")
            .data(serde_json::json!({ "id": id }).to_string()),
        core::Event::Frame(seq) => SseEvent::default()
            .event("frame")
            .data(serde_json::json!({ "seq": seq }).to_string()),
    }
}

fn activity_event(seq: u64) -> SseEvent {
    SseEvent::default()
        .event("activity")
        .data(serde_json::json!({ "seq": seq }).to_string())
}

fn resync_event() -> SseEvent {
    SseEvent::default().event("resync").data("{}")
}

/// What changes, as it changes, as server-sent events: `radio`,
/// `clients`, `contacts` and `channels` when what `/radio`, `/clients`,
/// `/contacts` or `/channels` answer changed; `message`, with its `id`,
/// when a text message was stored; `frame` and `activity`, with their
/// `seq`, when the traffic log or the splitter's activity log grew; and `resync`, first and whenever this
/// stream fell behind, to read everything again. Their data is a JSON
/// object. Several of a kind may come in a row: read again once per
/// moment, not once per event.
#[utoipa::path(get, path = "/events", tag = "events",
    responses((status = 200, content_type = "text/event-stream", body = String,
        description = "Server-sent events")))]
async fn events(
    State(state): State<AppState>,
) -> Sse<impl Stream<Item = Result<SseEvent, Infallible>>> {
    let rx = state.events.subscribe();
    let changes = futures::stream::unfold(rx, |mut rx| async move {
        let event = match rx.recv().await {
            Ok(event) => sse_event(event),
            Err(RecvError::Lagged(_)) => resync_event(),
            Err(RecvError::Closed) => return None,
        };
        Some((Ok(event), rx))
    });
    let activity = futures::stream::unfold(state.activity.subscribe(), |mut rx| async move {
        let event = match rx.recv().await {
            Ok(seq) => activity_event(seq),
            Err(RecvError::Lagged(_)) => resync_event(),
            Err(RecvError::Closed) => return None,
        };
        Some((Ok(event), rx))
    });
    let first = futures::stream::once(async { Ok(resync_event()) });
    let changes = futures::stream::select(changes, activity);
    Sse::new(futures::StreamExt::chain(first, changes)).keep_alive(KeepAlive::default())
}

// --- Commands ---

impl From<CommandError> for ApiError {
    fn from(e: CommandError) -> Self {
        match e {
            CommandError::RadioDown => ApiError::RadioDown,
        }
    }
}

/// Ask the core to do something; 202 once it is under way.
async fn command(state: &AppState, command: Command) -> Result<StatusCode, ApiError> {
    let done = ask(state, |reply| core::Query::Command(command, reply)).await?;
    done?;
    Ok(StatusCode::ACCEPTED)
}

/// Read the radio's contacts and channels again. Apps keep being served
/// the previous copy until it is done.
#[utoipa::path(post, path = "/radio/resync", tag = "radio",
    responses((status = 202, description = "Asked for"), (status = 409, body = ApiError)))]
async fn resync(State(state): State<AppState>) -> Result<StatusCode, ApiError> {
    command(&state, Command::Resync).await
}

/// Set the radio's clock to the splitter's.
#[utoipa::path(post, path = "/radio/time", tag = "radio",
    responses((status = 202, description = "Queued for the radio"), (status = 409, body = ApiError)))]
async fn set_time(State(state): State<AppState>) -> Result<StatusCode, ApiError> {
    command(&state, Command::SetTime).await
}

/// Reboot the radio. The splitter loses it, closes the apps' connections
/// and reconnects as soon as it is back.
#[utoipa::path(post, path = "/radio/reboot", tag = "radio",
    responses((status = 202, description = "Queued for the radio"), (status = 409, body = ApiError)))]
async fn reboot(State(state): State<AppState>) -> Result<StatusCode, ApiError> {
    command(&state, Command::Reboot).await
}

#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct AdvertQuery {
    /// Flooded through the repeaters; if not, only to those that hear the
    /// radio directly. Flooded if not given.
    flood: Option<bool>,
}

/// Have the radio send its advert, so others learn of it.
#[utoipa::path(post, path = "/radio/advert", tag = "radio", params(AdvertQuery),
    responses((status = 202, description = "Queued for the radio"), (status = 409, body = ApiError)))]
async fn advert(
    State(state): State<AppState>,
    Query(q): Query<AdvertQuery>,
) -> Result<StatusCode, ApiError> {
    command(
        &state,
        Command::Advert {
            flood: q.flood.unwrap_or(true),
        },
    )
    .await
}

/// The most a console line may take: what fits in a frame to the radio.
const CLI_LINE_MAX: usize = 160;
/// How long a console line may wait for its turn and its answer: the
/// radio's own timeout comes first, unless the queue is long.
const CLI_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Deserialize, ToSchema)]
pub struct CliLine {
    /// The line, as the radio's console takes it: `ver`, `get name`,
    /// `set tx 20`...
    line: String,
}

/// What the radio's console made of a line.
#[derive(Serialize, ToSchema)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum CliReply {
    /// What it said.
    Reply { text: String },
    /// It refused the command, with its error code: an old firmware has
    /// no console here.
    Refused { code: u8 },
    /// It said nothing in time: a `reboot`, or a radio that hangs.
    Silent,
    /// The link to it went before it answered.
    Lost,
}

/// Run a line on the radio's own console, as the apps' console does, and
/// wait for what it says. It takes its turn in the queue like any command.
/// A `set` changes the radio as the apps' settings do; what it says of
/// itself is read again after each line.
#[utoipa::path(post, path = "/radio/cli", tag = "radio", request_body = CliLine,
    responses((status = 200, body = CliReply), (status = 400, body = ApiError),
        (status = 409, body = ApiError)))]
async fn cli(
    State(state): State<AppState>,
    Json(asked): Json<CliLine>,
) -> Result<Json<CliReply>, ApiError> {
    let line = asked.line.trim().to_owned();
    if line.is_empty() || line.len() > CLI_LINE_MAX || line.contains(['\n', '\r', '\0']) {
        return Err(ApiError::BadLine);
    }
    let answer = ask(&state, |reply| core::Query::Cli(line, reply)).await??;
    let reply = match tokio::time::timeout(CLI_TIMEOUT, answer).await {
        Ok(Ok(CliAnswer::Reply(text))) => CliReply::Reply { text },
        Ok(Ok(CliAnswer::Refused(code))) => CliReply::Refused { code },
        Ok(Ok(CliAnswer::Silent)) => CliReply::Silent,
        Ok(Ok(CliAnswer::Lost)) | Ok(Err(_)) => CliReply::Lost,
        Err(_) => return Err(ApiError::CoreUnavailable),
    };
    Ok(Json(reply))
}

/// A contact's public key, as the path gives it in hex.
fn parse_key(given: &str) -> Result<[u8; 32], ApiError> {
    hex::decode(given.trim())
        .ok()
        .and_then(|k| <[u8; 32]>::try_from(k).ok())
        .ok_or(ApiError::BadKey)
}

/// Remove a contact from the radio, and from the cache once the radio
/// did. It comes back if the radio adds it again on hearing its advert.
#[utoipa::path(delete, path = "/contacts/{key}", tag = "contacts",
    params(("key" = String, Path, description = "Its public key, in hex")),
    responses((status = 202, description = "Queued for the radio"),
        (status = 400, body = ApiError), (status = 409, body = ApiError)))]
async fn remove_contact(
    State(state): State<AppState>,
    Path(key): Path<String>,
) -> Result<StatusCode, ApiError> {
    command(&state, Command::RemoveContact(parse_key(&key)?)).await
}

/// Forget the path the radio keeps to a contact: the next message to it
/// floods, and the answer brings a new path.
#[utoipa::path(post, path = "/contacts/{key}/reset-path", tag = "contacts",
    params(("key" = String, Path, description = "Its public key, in hex")),
    responses((status = 202, description = "Queued for the radio"),
        (status = 400, body = ApiError), (status = 409, body = ApiError)))]
async fn reset_path(
    State(state): State<AppState>,
    Path(key): Path<String>,
) -> Result<StatusCode, ApiError> {
    command(&state, Command::ResetPath(parse_key(&key)?)).await
}

/// A contact as the MeshCore apps add it: the link and its QR code.
#[derive(Serialize, ToSchema)]
pub struct Share {
    /// `meshcore://contact/add?name=…&public_key=…&type=…`
    url: String,
    /// The QR code of the link, as an SVG image.
    svg: String,
}

/// Text for a query string: what is not a letter, a digit or `-._~` as
/// `%XX`.
fn url_encoded(text: &str) -> String {
    text.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// The number the apps give each kind of node in a contact link.
fn type_number(node_type: &str) -> u8 {
    match node_type {
        "repeater" => 2,
        "room" => 3,
        "sensor" => 4,
        _ => 1,
    }
}

fn share_of(name: &str, key: &str, kind: u8) -> Option<Share> {
    let url = format!(
        "meshcore://contact/add?name={}&public_key={key}&type={kind}",
        url_encoded(name)
    );
    let svg = qrcode::QrCode::new(url.as_bytes())
        .ok()?
        .render::<qrcode::render::svg::Color>()
        .quiet_zone(true)
        .dark_color(qrcode::render::svg::Color("#111111"))
        .light_color(qrcode::render::svg::Color("#ffffff"))
        .build();
    Some(Share { url, svg })
}

/// The radio itself as a contact the MeshCore apps can add, from what it
/// said of itself.
#[utoipa::path(get, path = "/radio/share", tag = "radio",
    responses((status = 200, body = Share), (status = 404, body = ApiError),
        (status = 503, body = ApiError)))]
async fn radio_share(State(state): State<AppState>) -> Result<Json<Share>, ApiError> {
    let me = ask(&state, core::Query::Radio)
        .await?
        .self_info
        .ok_or(ApiError::NoSelfInfo)?;
    share_of(&me.name, &me.public_key, type_number(&me.node_type))
        .map(Json)
        .ok_or(ApiError::NoSelfInfo)
}

/// A contact kept, as the MeshCore apps add it.
#[utoipa::path(get, path = "/contacts/{key}/share", tag = "contacts",
    params(("key" = String, Path, description = "Its public key, in hex")),
    responses((status = 200, body = Share), (status = 400, body = ApiError),
        (status = 404, body = ApiError), (status = 500, body = ApiError)))]
async fn contact_share(
    State(state): State<AppState>,
    Path(key): Path<String>,
) -> Result<Json<Share>, ApiError> {
    let key = parse_key(&key)?;
    let contact = state
        .state
        .panel_contacts()
        .await?
        .into_iter()
        .find(|c| c.public_key == key)
        .ok_or(ApiError::UnknownContact)?;
    let kind = u8::try_from(contact.contact_type)
        .ok()
        .filter(|k| (1..=4).contains(k))
        .unwrap_or(1);
    share_of(&contact.name, &hex::encode(key), kind)
        .map(Json)
        .ok_or(ApiError::UnknownContact)
}

// --- Database ---

#[derive(Serialize, ToSchema)]
pub struct Database {
    /// Its size on disk, in bytes.
    size: i64,
    /// Of it, bytes freed and not given back yet.
    free: i64,
    contacts: i64,
    channels: i64,
    messages: i64,
    /// Unix times the oldest and the newest message kept arrived at.
    oldest_message: Option<i64>,
    newest_message: Option<i64>,
    /// Raw frames recorded from the radio (`--record-radio-rx`).
    raw_rx: i64,
    /// App identities (port and name) it remembers.
    clients: i64,
    /// Hours of figures kept for the panel's charts, and when the first
    /// of them starts (unix time).
    hours: i64,
    first_hour: Option<i64>,
}

/// What the splitter's database holds.
#[utoipa::path(get, path = "/database", tag = "database",
    responses((status = 200, body = Database), (status = 500, body = ApiError)))]
async fn database(State(state): State<AppState>) -> Result<Json<Database>, ApiError> {
    let stats = state.state.stats().await?;
    Ok(Json(Database {
        size: stats.size,
        free: stats.free,
        contacts: stats.contacts,
        channels: stats.channels,
        messages: stats.messages,
        oldest_message: stats.oldest,
        newest_message: stats.newest,
        raw_rx: stats.raw_rx,
        clients: stats.clients,
        hours: stats.hours,
        first_hour: stats.first_hour,
    }))
}

/// Rebuild the database, giving all the space freed back to the disk.
/// While it runs the splitter waits to store messages.
#[utoipa::path(post, path = "/database/vacuum", tag = "database",
    responses((status = 200, body = Database), (status = 500, body = ApiError)))]
async fn vacuum(State(state): State<AppState>) -> Result<Json<Database>, ApiError> {
    state.state.vacuum().await?;
    tracing::info!("panel: database vacuumed");
    database(State(state)).await
}

/// A copy of the database as it is now: an SQLite file.
#[utoipa::path(get, path = "/database/backup", tag = "database",
    responses((status = 200, content_type = "application/vnd.sqlite3", body = Vec<u8>,
        description = "The database"), (status = 500, body = ApiError)))]
async fn backup(State(state): State<AppState>) -> Result<Response, ApiError> {
    let bytes = state.state.backup().await?;
    let name = chrono::Local::now().format("coresplitter-%Y%m%d-%H%M%S.db");
    Ok((
        [
            (header::CONTENT_TYPE, "application/vnd.sqlite3".to_owned()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{name}\""),
            ),
        ],
        bytes,
    )
        .into_response())
}

#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct WhichMessages {
    /// Only those that arrived more than this many days ago; all if not
    /// given.
    older_than_days: Option<u32>,
    /// Only those on this channel, by its index.
    channel: Option<i64>,
    /// Only those this contact sent, by its public key in hex.
    contact: Option<String>,
}

#[derive(Serialize, ToSchema)]
pub struct Deleted {
    deleted: u64,
}

/// Delete messages kept for the apps: those older than some days, or all;
/// only a channel's or a contact's, if given. The apps that were away
/// will not get them.
#[utoipa::path(delete, path = "/messages", tag = "messages", params(WhichMessages),
    responses((status = 200, body = Deleted), (status = 400, body = ApiError),
        (status = 500, body = ApiError)))]
async fn delete_messages(
    State(state): State<AppState>,
    Query(which): Query<WhichMessages>,
) -> Result<Json<Deleted>, ApiError> {
    let before = which
        .older_than_days
        .map(|days| chrono::Utc::now().timestamp() - i64::from(days) * 86_400);
    let contact = which
        .contact
        .as_deref()
        .filter(|c| !c.is_empty())
        .map(parse_key)
        .transpose()?;
    let deleted = state
        .state
        .delete_messages(before, which.channel, contact.as_ref().map(|k| &k[..]))
        .await?;
    tracing::info!(
        deleted,
        older_than_days = which.older_than_days,
        channel = which.channel,
        contact = contact.map(hex::encode),
        "panel: messages deleted"
    );
    let _ = state.events.send(core::Event::Clients);
    Ok(Json(Deleted { deleted }))
}

/// Forget an app identity: if that app connects to that port again it is
/// treated as new, and gets nothing of what came meanwhile.
#[utoipa::path(delete, path = "/clients/{port}/{app}", tag = "clients",
    params(("port" = u16, Path, description = "Its frontend port"),
        ("app" = String, Path, description = "The name it gives in APP_START")),
    responses((status = 204, description = "Forgotten"), (status = 404, body = ApiError),
        (status = 500, body = ApiError)))]
async fn forget_client(
    State(state): State<AppState>,
    Path((port, app)): Path<(u16, String)>,
) -> Result<StatusCode, ApiError> {
    if !state.state.forget_client(port, &app).await? {
        return Err(ApiError::UnknownClient);
    }
    tracing::info!(port, app = %app, "panel: client forgotten");
    let _ = state.events.send(core::Event::Clients);
    Ok(StatusCode::NO_CONTENT)
}

// --- Traffic ---

#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct FramesQuery {
    /// Only frames before this place in the log: the `seq` of the last
    /// one of the previous page.
    before: Option<u64>,
    /// Only frames after this place: the newest `seq` already had.
    after: Option<u64>,
    /// How many, 100 if not given, 2000 at most.
    limit: Option<usize>,
    /// Only `to_radio` or `from_radio`.
    direction: Option<String>,
    /// Only frames of this code, as a number (`2`) or in hex (`0x02`).
    code: Option<String>,
    /// Only those an `app`, the `splitter` or the `panel` sent or got.
    party: Option<String>,
    /// Only those this app's port sent or got.
    port: Option<u16>,
    /// Only packets the radio heard (LOG_RX_DATA).
    heard: Option<bool>,
    /// Only packets heard of this type: `ADVERT`, `TXT_MSG`...
    payload_type: Option<String>,
}

fn code_of(given: &str) -> Option<u8> {
    match given
        .strip_prefix("0x")
        .or_else(|| given.strip_prefix("0X"))
    {
        Some(hex) => u8::from_str_radix(hex, 16).ok(),
        None => given.parse().ok(),
    }
}

/// The last frames between the apps, the splitter and the radio, newest
/// first, with who sent each, where each answer went and what became of
/// each command; and the packets the radio heard. Kept in memory: the log
/// starts empty on every start.
#[utoipa::path(get, path = "/frames", tag = "traffic", params(FramesQuery),
    responses((status = 200, body = [traffic::Frame]), (status = 400, body = ApiError),
        (status = 503, body = ApiError)))]
async fn frames(
    State(state): State<AppState>,
    Query(q): Query<FramesQuery>,
) -> Result<Json<Vec<traffic::Frame>>, ApiError> {
    let given = |v: Option<String>| v.filter(|v| !v.is_empty());
    let direction = match given(q.direction).as_deref() {
        None => None,
        Some("to_radio") => Some(traffic::Direction::ToRadio),
        Some("from_radio") => Some(traffic::Direction::FromRadio),
        Some(_) => return Err(ApiError::BadFilter),
    };
    let code = match given(q.code) {
        None => None,
        Some(c) => Some(code_of(&c).ok_or(ApiError::BadFilter)?),
    };
    let party = given(q.party);
    if party
        .as_deref()
        .is_some_and(|p| !matches!(p, "app" | "splitter" | "panel"))
    {
        return Err(ApiError::BadFilter);
    }
    let filter = traffic::Filter {
        before: q.before,
        after: q.after,
        limit: q.limit.unwrap_or(100).clamp(1, traffic::LOG_MAX),
        direction,
        code,
        party,
        port: q.port,
        heard: q.heard.unwrap_or(false),
        payload_type: given(q.payload_type),
    };
    Ok(Json(
        ask(&state, |tx| core::Query::Frames(filter, tx)).await?,
    ))
}

/// A field of a frame, decoded.
#[derive(Serialize, ToSchema)]
pub struct Field {
    name: String,
    value: String,
}

/// A frame opened: what the log says of it, and all it carries.
#[derive(Serialize, ToSchema)]
pub struct FrameDetail {
    #[serde(flatten)]
    frame: traffic::Frame,
    /// Its fields, decoded, by name.
    fields: Vec<Field>,
    /// The frame's bytes, in hex.
    bytes: String,
    /// A LOG_RX_DATA: the payload of the packet heard, in hex.
    payload: Option<String>,
}

fn fields_of(frame: &traffic::Frame) -> Vec<Field> {
    let decoded = match frame.direction {
        traffic::Direction::ToRadio => decode_command_payload(frame.code, &frame.raw),
        traffic::Direction::FromRadio => decode_response_payload(frame.code, &frame.raw),
    };
    let mut fields: Vec<Field> = decoded
        .unwrap_or_default()
        .into_iter()
        .map(|(name, v)| Field {
            name,
            value: match v {
                DecodedValue::String(s) => s,
                DecodedValue::Integer(i) => i.to_string(),
                DecodedValue::Float(f) => format!("{f:.2}"),
                DecodedValue::Bool(b) => b.to_string(),
            },
        })
        .collect();
    fields.sort_by(|a, b| a.name.cmp(&b.name));
    fields
}

/// One frame of the log, opened, by its place in it.
#[utoipa::path(get, path = "/frames/{seq}", tag = "traffic",
    params(("seq" = u64, Path, description = "Its place in the log")),
    responses((status = 200, body = FrameDetail), (status = 404, body = ApiError),
        (status = 503, body = ApiError)))]
async fn frame(
    State(state): State<AppState>,
    Path(seq): Path<u64>,
) -> Result<Json<FrameDetail>, ApiError> {
    let frame = ask(&state, |tx| core::Query::Frame(seq, tx))
        .await?
        .ok_or(ApiError::UnknownFrame)?;
    let payload = (frame.code == 0x88)
        .then(|| info::Heard::parse(&frame.raw))
        .flatten()
        .map(|h| hex::encode(h.payload));
    Ok(Json(FrameDetail {
        fields: fields_of(&frame),
        bytes: hex::encode(&frame.raw),
        payload,
        frame,
    }))
}

/// What went through since the splitter started: by command, push, app,
/// packet type, hops and hour.
#[utoipa::path(get, path = "/stats", tag = "traffic",
    responses((status = 200, body = traffic::Stats), (status = 503, body = ApiError)))]
async fn stats(State(state): State<AppState>) -> Result<Json<traffic::Stats>, ApiError> {
    Ok(Json(ask(&state, core::Query::Stats).await?))
}

#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct Span {
    /// Unix time to start from; a day ago if not given.
    since: Option<i64>,
    /// Seconds each step adds up: a whole number of hours, an hour if not
    /// given.
    step: Option<i64>,
    /// Seconds east of UTC the steps are counted in, so days start at
    /// local midnight: 7200 for UTC+2. 0 if not given.
    offset: Option<i64>,
}

/// The figures of a stretch of time, added up.
#[derive(Serialize, ToSchema)]
pub struct Step {
    /// Unix time it starts at.
    start: i64,
    /// Packets the radio heard.
    heard: i64,
    /// Packets the radio took to send for the apps and the panel.
    sent: i64,
    /// Average battery, volts; `null` with no sample.
    battery: Option<f64>,
    battery_samples: i64,
    /// Average airtime spent receiving, percent: how busy the channel is.
    util: Option<f64>,
    util_samples: i64,
    /// Average airtime spent sending, percent.
    air_tx: Option<f64>,
    /// Average noise floor, dBm.
    noise: Option<f64>,
}

/// The kept figures, step by step.
#[derive(Serialize, ToSchema)]
pub struct History {
    /// When the first hour kept starts (unix time); `null` with none.
    first: Option<i64>,
    /// Seconds a step adds up.
    step: i64,
    /// Oldest first. A step missing is one the splitter was not running
    /// in, not one with nothing heard.
    steps: Vec<Step>,
}

fn mean(sum: f64, n: i64) -> Option<f64> {
    (n > 0).then_some(sum / n as f64)
}

/// Traffic, battery, airtime and noise, an hour at a time as the splitter
/// keeps them (as long as `--stats-retention-days` says), added up in
/// longer steps if asked.
#[utoipa::path(get, path = "/stats/history", tag = "traffic", params(Span),
    responses((status = 200, body = History), (status = 400, body = ApiError),
        (status = 500, body = ApiError), (status = 503, body = ApiError)))]
async fn history(
    State(state): State<AppState>,
    Query(span): Query<Span>,
) -> Result<Json<History>, ApiError> {
    const HOUR: i64 = 3600;
    let now = chrono::Utc::now().timestamp();
    let step = span.step.unwrap_or(HOUR);
    let since = span.since.unwrap_or(now - 24 * HOUR);
    let offset = span.offset.unwrap_or(0);
    if step < HOUR || step % HOUR != 0 || offset.abs() > 14 * HOUR || (now - since) / step > 2000 {
        return Err(ApiError::BadSpan);
    }
    // The hours going on are written first, to count to this very moment.
    let live = ask(&state, core::Query::Hours).await?;
    state.state.save_hours(&live).await?;
    let steps = state
        .state
        .hours(since, step, offset)
        .await?
        .into_iter()
        .map(|r| Step {
            start: r.start,
            heard: r.heard,
            sent: r.sent,
            battery: mean(r.battery_sum, r.battery_n),
            battery_samples: r.battery_n,
            util: mean(r.util_sum, r.util_n),
            util_samples: r.util_n,
            air_tx: mean(r.air_sum, r.air_n),
            noise: mean(r.noise_sum, r.noise_n),
        })
        .collect();
    Ok(Json(History {
        first: state.state.first_hour().await?,
        step,
        steps,
    }))
}

/// Every hour kept, as CSV: when it starts (UTC), packets heard and
/// sent, and the averages of battery (volts), airtime receiving and
/// sending (percent) and noise floor (dBm), with how many samples went
/// into them (empty with none).
#[utoipa::path(get, path = "/stats/history.csv", tag = "traffic",
    responses((status = 200, content_type = "text/csv", body = String,
        description = "One row an hour, oldest first"),
        (status = 500, body = ApiError), (status = 503, body = ApiError)))]
async fn history_csv(State(state): State<AppState>) -> Result<Response, ApiError> {
    use std::fmt::Write as _;
    let live = ask(&state, core::Query::Hours).await?;
    state.state.save_hours(&live).await?;
    let mean = |sum: f64, n: i64, places: usize| {
        mean(sum, n).map_or_else(String::new, |m| format!("{m:.places$}"))
    };
    let mut csv = String::from(
        "start,heard,sent,battery,battery_samples,util,util_samples,air_tx,air_tx_samples,\
         noise,noise_samples\r\n",
    );
    for h in state.state.hours(0, 3600, 0).await? {
        let start = chrono::DateTime::from_timestamp(h.start, 0)
            .map(|t| t.format("%Y-%m-%dT%H:%M:%SZ").to_string())
            .unwrap_or_default();
        let _ = write!(
            csv,
            "{start},{},{},{},{},{},{},{},{},{},{}\r\n",
            h.heard,
            h.sent,
            mean(h.battery_sum, h.battery_n, 3),
            h.battery_n,
            mean(h.util_sum, h.util_n, 2),
            h.util_n,
            mean(h.air_sum, h.air_n, 2),
            h.air_n,
            mean(h.noise_sum, h.noise_n, 1),
            h.noise_n,
        );
    }
    let name = chrono::Local::now().format("coresplitter-hours-%Y%m%d.csv");
    Ok((
        [
            (header::CONTENT_TYPE, "text/csv; charset=utf-8".to_owned()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{name}\""),
            ),
        ],
        csv,
    )
        .into_response())
}

/// What the radio said of itself each time the splitter asked (every two
/// minutes): battery, storage, uptime, noise floor, airtime and packet
/// counters. Oldest first; kept in memory, a day's worth.
#[utoipa::path(get, path = "/radio/health", tag = "radio",
    responses((status = 200, body = traffic::Health), (status = 503, body = ApiError)))]
async fn health(State(state): State<AppState>) -> Result<Json<traffic::Health>, ApiError> {
    Ok(Json(ask(&state, core::Query::Health).await?))
}

// --- Activity ---

#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct ActivityQuery {
    /// Only entries before this place: the `seq` of the last one of the
    /// previous page.
    before: Option<u64>,
    /// Only entries after this place: the newest `seq` already had.
    after: Option<u64>,
    /// How many, 200 if not given, 1000 at most.
    limit: Option<usize>,
    /// `warn` for warnings and errors only.
    level: Option<String>,
}

/// What the splitter did, newest first: what it logged from INFO up, the
/// radio coming and going, apps connecting... whatever `--log-level` the
/// console has, but each frame, which the traffic view shows. Kept in
/// memory: it starts empty on every start.
#[utoipa::path(get, path = "/activity", tag = "activity", params(ActivityQuery),
    responses((status = 200, body = [activity::Entry])))]
async fn activity(
    State(state): State<AppState>,
    Query(q): Query<ActivityQuery>,
) -> Json<Vec<activity::Entry>> {
    let warnings = matches!(q.level.as_deref(), Some("warn" | "error"));
    let limit = q.limit.unwrap_or(200).clamp(1, activity::KEPT);
    Json(state.activity.entries(q.after, q.before, warnings, limit))
}

/// A broker the radio publishes to, as its task says it is.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct MqttBroker {
    /// Its URL, without user or password.
    name: String,
    /// `<prefix>/<IATA>/<KEY>`, once the radio has said its key.
    topic: Option<String>,
    /// `radio`: waiting for the radio; `connecting`; `connected`;
    /// `waiting`: lost or refused, to be tried again.
    link: String,
    /// The MQTT spoken, while connected.
    version: Option<String>,
    /// Unix time it connected at, while connected.
    since: Option<i64>,
    /// Packets published to it since the start, and when the last went.
    packets: u64,
    last_packet: Option<i64>,
    last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct Mqtt {
    /// Whether this build publishes to MQTT at all (`--features mqtt`).
    built: bool,
    /// The brokers given with `--mqtt-broker`; none if none were.
    brokers: Vec<MqttBroker>,
}

#[cfg(feature = "mqtt")]
fn mqtt_brokers(source: &super::MqttSource) -> Vec<MqttBroker> {
    use crate::mqtt::Link;
    let Some(brokers) = source else {
        return Vec::new();
    };
    brokers
        .lock()
        .unwrap()
        .iter()
        .map(|b| MqttBroker {
            name: b.name.clone(),
            topic: b.topic.clone(),
            link: match b.link {
                Link::Radio => "radio",
                Link::Connecting => "connecting",
                Link::Connected => "connected",
                Link::Waiting => "waiting",
            }
            .to_owned(),
            version: b.version.clone(),
            since: b.since,
            packets: b.packets,
            last_packet: b.last_packet,
            last_error: b.last_error.clone(),
        })
        .collect()
}

#[cfg(not(feature = "mqtt"))]
fn mqtt_brokers((): &super::MqttSource) -> Vec<MqttBroker> {
    Vec::new()
}

/// The MQTT brokers the radio publishes what it hears to, as a MeshCore
/// observer, and how each is doing.
#[utoipa::path(get, path = "/mqtt", tag = "mqtt", responses((status = 200, body = Mqtt)))]
async fn mqtt(State(state): State<AppState>) -> Json<Mqtt> {
    Json(Mqtt {
        built: cfg!(feature = "mqtt"),
        brokers: mqtt_brokers(&state.mqtt),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_channel_text_names_its_sender() {
        assert_eq!(
            sender_of("Base: hello: there"),
            (Some("Base".into()), "hello: there".into())
        );
        assert_eq!(sender_of("no sender"), (None, "no sender".into()));
        assert_eq!(sender_of(": empty"), (None, ": empty".into()));
    }

    #[test]
    fn a_hashtag_secret_comes_from_the_name_with_its_hash() {
        let galicia = hex::decode("4c11aca74add2b2182ae5d688ffeb561").unwrap();
        assert_eq!(hashtag_secret("Galicia")[..], galicia[..]);
        assert_eq!(hashtag_secret("#Galicia")[..], galicia[..]);
    }
}
