//! The radio as a MeshCore observer: what it hears, published to MQTT
//! brokers as the observers publish it, for Meshview Core, LetsMesh's
//! analyzer and the like. Only built with `--features mqtt`; then on when
//! brokers are given.
//!
//! Each broker has a task of its own, which follows the radio: it
//! connects once the radio has said who it is, under the radio's key, and
//! leaves when the radio goes, saying `offline` first. Its will says the
//! same if the splitter goes without a word. Every packet the radio logs
//! (LOG_RX_DATA) goes to `<prefix>/<IATA>/<KEY>/packets`; the status, to
//! `.../status`, retained, as it connects and every few minutes.

mod broker;
mod message;
mod token;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use lora_mqtt::{Options, Version, Will, rustls};
use tokio::sync::{broadcast, mpsc, oneshot, watch};

use crate::core::{Event, Query, RadioState, RadioView};
pub use broker::BrokerSpec;
use message::Observer;

/// The first wait before trying a broker again; it doubles up to a
/// minute, and is back to this once a connection has lasted a minute.
const FIRST_RETRY: Duration = Duration::from_secs(1);
const LAST_RETRY: Duration = Duration::from_secs(60);
/// A token is made again this long before it ends.
const TOKEN_MARGIN_SECS: i64 = 300;

/// What `--mqtt-*` says.
#[derive(Debug, Clone)]
pub struct MqttConfig {
    pub brokers: Vec<BrokerSpec>,
    /// The region, for the brokers that do not say one of their own.
    pub iata: Option<String>,
    pub owner: Option<String>,
    pub email: Option<String>,
    /// Publish the radio's position in its status.
    pub position: bool,
    pub status_every: Duration,
}

impl MqttConfig {
    /// The brokers, read; none means no MQTT.
    pub fn new(
        brokers: &[String],
        iata: Option<&str>,
        owner: Option<String>,
        email: Option<String>,
        position: bool,
        status_secs: u64,
    ) -> Result<Option<Self>> {
        let brokers = brokers
            .iter()
            .map(|b| BrokerSpec::parse(b.trim()))
            .collect::<Result<Vec<_>, _>>()
            .map_err(anyhow::Error::msg)?;
        if brokers.is_empty() {
            return Ok(None);
        }
        let iata = iata
            .map(broker::iata)
            .transpose()
            .map_err(anyhow::Error::msg)?;
        if iata.is_none()
            && let Some(b) = brokers.iter().find(|b| b.iata.is_none())
        {
            anyhow::bail!(
                "{} has no region: give --mqtt-iata (an airport code, as GAL or MAD), \
                 or ?iata= after it",
                b.name
            );
        }
        if let Some(owner) = &owner
            && (owner.len() != 64 || !owner.bytes().all(|c| c.is_ascii_hexdigit()))
        {
            anyhow::bail!("--mqtt-owner is a public key: 64 hexadecimal characters");
        }
        Ok(Some(Self {
            brokers,
            iata,
            owner,
            email,
            position,
            status_every: Duration::from_secs(status_secs.max(30)),
        }))
    }
}

/// Where a broker's task is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Link {
    /// Waiting for the radio to say who it is.
    Radio,
    Connecting,
    Connected,
    /// Lost or refused; waiting to try again.
    Waiting,
}

/// A broker as the panel shows it.
#[derive(Debug, Clone)]
#[cfg_attr(not(feature = "panel"), allow(dead_code))]
pub struct BrokerView {
    /// Its URL, without user or password.
    pub name: String,
    /// `<prefix>/<IATA>/<KEY>`, once known.
    pub topic: Option<String>,
    pub link: Link,
    /// The MQTT spoken, while connected.
    pub version: Option<String>,
    /// Unix time it connected at, while connected.
    pub since: Option<i64>,
    /// Packets published since the start.
    pub packets: u64,
    /// Unix time of the last packet published.
    pub last_packet: Option<i64>,
    pub last_error: Option<String>,
}

/// The brokers, as their tasks say they are.
pub type Brokers = Arc<Mutex<Vec<BrokerView>>>;

/// What every broker's task shares.
struct Shared {
    config: MqttConfig,
    tls: Arc<rustls::ClientConfig>,
    queries: mpsc::UnboundedSender<Query>,
    client: String,
    views: Brokers,
}

/// The brokers' tasks: what they say of themselves, and their ends.
pub struct Uplink {
    #[cfg_attr(not(feature = "panel"), allow(dead_code))]
    pub brokers: Brokers,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Uplink {
    /// Waits for every broker to be told `offline`, once the splitter is
    /// stopping; a second at most.
    pub async fn stopped(self) {
        let _ = tokio::time::timeout(
            Duration::from_secs(1),
            futures::future::join_all(self.tasks),
        )
        .await;
    }
}

/// Starts a task for each broker.
pub fn start(
    config: MqttConfig,
    queries: mpsc::UnboundedSender<Query>,
    pushes: &broadcast::Sender<Vec<u8>>,
    events: &broadcast::Sender<Event>,
    shutdown: watch::Receiver<bool>,
) -> Uplink {
    let roots = rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    // ring, as Meshview Core: aws-lc, rustls's own, wants cmake and a C
    // toolchain to cross compile. rustls 0.23.48 deprecates it for having
    // no post-quantum key exchange, which no MQTT broker asks for yet.
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let tls = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .expect("ring speaks TLS 1.2 and 1.3")
        .with_root_certificates(roots)
        .with_no_client_auth();
    let views: Brokers = Arc::new(Mutex::new(
        config
            .brokers
            .iter()
            .map(|b| BrokerView {
                name: b.name.clone(),
                topic: None,
                link: Link::Radio,
                version: None,
                since: None,
                packets: 0,
                last_packet: None,
                last_error: None,
            })
            .collect(),
    ));
    let shared = Arc::new(Shared {
        tls: Arc::new(tls),
        queries,
        client: format!("coresplitter/{}", crate::cli::VERSION),
        views: views.clone(),
        config,
    });
    let tasks = (0..shared.config.brokers.len())
        .map(|index| {
            tracing::info!(broker = %shared.config.brokers[index].name, "mqtt: publishing what the radio hears");
            tokio::spawn(run(
                shared.clone(),
                index,
                pushes.subscribe(),
                events.subscribe(),
                shutdown.clone(),
            ))
        })
        .collect();
    Uplink {
        brokers: views,
        tasks,
    }
}

/// Asks the core how the radio is.
async fn radio(queries: &mpsc::UnboundedSender<Query>) -> Option<RadioView> {
    let (reply, answer) = oneshot::channel();
    queries.send(Query::Radio(reply)).ok()?;
    answer.await.ok()
}

/// Whether the radio is there, and has said who it is.
fn observer_of(view: &RadioView) -> Option<Observer> {
    if !matches!(view.state, RadioState::Up | RadioState::Syncing) {
        return None;
    }
    Observer::of(view)
}

/// Whether the radio is still the observer's: there, and not saying it is
/// another. What it says of itself is read again after an app changes it,
/// and is missing meanwhile, which is no reason to leave.
fn still_there(view: Option<&RadioView>, key: &str) -> bool {
    view.is_some_and(|view| {
        matches!(view.state, RadioState::Up | RadioState::Syncing)
            && view
                .self_info
                .as_ref()
                .is_none_or(|me| me.public_key.eq_ignore_ascii_case(key))
    })
}

/// Why a connection ended.
enum End {
    /// The splitter is stopping.
    Shutdown,
    /// The radio went, or is another now.
    Radio,
    /// Its token is about to end.
    Token,
    /// The broker refused, was lost or went silent.
    Failed(String),
}

/// A broker's task: connected while the radio is there, retrying while
/// the broker is not.
async fn run(
    shared: Arc<Shared>,
    index: usize,
    mut pushes: broadcast::Receiver<Vec<u8>>,
    mut events: broadcast::Receiver<Event>,
    mut shutdown: watch::Receiver<bool>,
) {
    let spec = &shared.config.brokers[index];
    let view = |f: fn(&mut BrokerView)| {
        if let Some(v) = shared.views.lock().unwrap().get_mut(index) {
            f(v);
        }
    };
    let set = |f: Box<dyn FnOnce(&mut BrokerView) + Send>| {
        if let Some(v) = shared.views.lock().unwrap().get_mut(index) {
            f(v);
        }
    };
    let mut retry = FIRST_RETRY;
    // The version the broker took, kept for good once one was.
    let mut version = spec.version;
    loop {
        view(|v| {
            v.link = Link::Radio;
            v.since = None;
            v.version = None;
        });
        // Until the radio says who it is.
        let observer = loop {
            if let Some(view) = radio(&shared.queries).await
                && let Some(observer) = observer_of(&view)
            {
                break observer;
            }
            tokio::select! {
                _ = shutdown.wait_for(|stop| *stop) => return,
                event = events.recv() => {
                    if matches!(event, Err(broadcast::error::RecvError::Closed)) {
                        return;
                    }
                }
            }
        };
        let iata = spec
            .iata
            .as_deref()
            .or(shared.config.iata.as_deref())
            .unwrap_or("XXX");
        let topic = format!("{}/{iata}/{}", spec.prefix, observer.key);
        let t = topic.clone();
        set(Box::new(move |v| {
            v.topic = Some(t);
            v.link = Link::Connecting;
        }));

        let started = tokio::time::Instant::now();
        let end = match connect(&shared, index, &observer, &topic, &mut version).await {
            Ok((client, expires)) => {
                let said = client.version().to_string();
                let s = said.clone();
                set(Box::new(move |v| {
                    v.link = Link::Connected;
                    v.since = Some(chrono::Utc::now().timestamp());
                    v.version = Some(s);
                    v.last_error = None;
                }));
                tracing::info!(broker = %spec.name, topic = %topic, version = %said, "mqtt: connected");
                serve(
                    &shared,
                    index,
                    client,
                    &observer,
                    &topic,
                    expires,
                    &mut pushes,
                    &mut events,
                    &mut shutdown,
                )
                .await
            }
            Err(e) => End::Failed(e),
        };
        match end {
            End::Shutdown => return,
            End::Radio | End::Token => retry = FIRST_RETRY,
            End::Failed(e) => {
                if started.elapsed() >= LAST_RETRY {
                    retry = FIRST_RETRY;
                }
                tracing::warn!(broker = %spec.name, error = %e, retry_secs = retry.as_secs(), "mqtt: not connected");
                let error = e.clone();
                set(Box::new(move |v| {
                    v.link = Link::Waiting;
                    v.since = None;
                    v.version = None;
                    v.last_error = Some(error);
                }));
                tokio::select! {
                    _ = shutdown.wait_for(|stop| *stop) => return,
                    () = tokio::time::sleep(retry) => {}
                }
                retry = (retry * 2).min(LAST_RETRY);
            }
        }
    }
}

/// Connects as the observer: its client id, its will, and a token if the
/// broker wants one. The version the broker took is kept in `version`.
/// Answers the client, and when its token ends, if it has one.
async fn connect(
    shared: &Shared,
    index: usize,
    observer: &Observer,
    topic: &str,
    version: &mut Option<Version>,
) -> Result<(lora_mqtt::Client, Option<tokio::time::Instant>), String> {
    let spec = &shared.config.brokers[index];
    let mut broker = lora_mqtt::Broker::new(spec.host.clone(), spec.port);
    if spec.tls {
        broker = broker.tls(shared.tls.clone());
    }
    if let Some(path) = &spec.websocket {
        broker = broker.websocket(path.clone());
    }
    // The broker throws off a second client with the same id: one per
    // radio, and per broker when there are several, as the observers'
    // bridges do, within MQTT 3.1.1's 23 characters.
    let id = if shared.config.brokers.len() > 1 {
        format!("coresplitter_{}_{index}", &observer.key[..8])
    } else {
        format!("coresplitter_{}", &observer.key[..10])
    };
    let mut options = Options::new(id);
    let offline = message::status(
        false,
        observer,
        None,
        &shared.client,
        shared.config.position,
        chrono::Utc::now(),
    );
    options.will = Some(Will::new(format!("{topic}/status"), offline.to_string()).retained());
    let mut expires = None;
    if spec.token {
        let issued = chrono::Utc::now().timestamp();
        let unsigned = token::unsigned(&token::Claims {
            key: &observer.key,
            audience: &spec.host,
            issued,
            owner: shared.config.owner.as_deref(),
            email: shared.config.email.as_deref(),
            client: &shared.client,
        });
        let (reply, answer) = oneshot::channel();
        shared
            .queries
            .send(Query::Sign(unsigned.clone().into_bytes(), reply))
            .map_err(|_| "the splitter is stopping".to_owned())?;
        let signature = answer
            .await
            .map_err(|_| "the splitter is stopping".to_owned())?
            .map_err(|e| format!("no token: {e}"))?;
        options.username = Some(token::user(&observer.key));
        options.password = Some(token::signed(&unsigned, &signature));
        let lasts = token::LIFETIME_SECS - TOKEN_MARGIN_SECS;
        expires = Some(tokio::time::Instant::now() + Duration::from_secs(lasts.unsigned_abs()));
    } else {
        options.username.clone_from(&spec.user);
        options.password.clone_from(&spec.password);
    }
    let versions: &[Version] = match version {
        Some(v) => &[*v],
        None => &[Version::V5, Version::V311],
    };
    let mut last = String::new();
    for &v in versions {
        options.version = v;
        match lora_mqtt::connect(&broker, &options).await {
            Ok(client) => {
                *version = Some(v);
                return Ok((client, expires));
            }
            // A broker that does not speak MQTT 5 may refuse it or hang up.
            Err(e @ (lora_mqtt::Error::Refused(_) | lora_mqtt::Error::Closed)) => {
                last = e.to_string();
            }
            Err(e) => return Err(e.to_string()),
        }
    }
    Err(last)
}

/// Publishes while connected: every packet heard, and the status now and
/// then. Ends saying `offline` when the radio or the splitter goes.
#[allow(clippy::too_many_arguments)]
async fn serve(
    shared: &Shared,
    index: usize,
    mut client: lora_mqtt::Client,
    observer: &Observer,
    topic: &str,
    expires: Option<tokio::time::Instant>,
    pushes: &mut broadcast::Receiver<Vec<u8>>,
    events: &mut broadcast::Receiver<Event>,
    shutdown: &mut watch::Receiver<bool>,
) -> End {
    let status_topic = format!("{topic}/status");
    let packets_topic = format!("{topic}/packets");
    let status = |online: bool, view: Option<&RadioView>| {
        message::status(
            online,
            observer,
            view,
            &shared.client,
            shared.config.position,
            chrono::Utc::now(),
        )
        .to_string()
    };
    // The first status goes before the radio has told its stats; it goes
    // again as soon as it has.
    let mut stats_said = false;
    let mut status_tick = tokio::time::interval(shared.config.status_every);
    status_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Leaving: `offline`, retained, then a DISCONNECT, which keeps the
    // will unsaid.
    let leave = async |mut client: lora_mqtt::Client, end: End| {
        let _ = client.publish(&status_topic, status(false, None).as_bytes(), true);
        client.disconnect().await;
        end
    };
    loop {
        tokio::select! {
            // The guard `wait_for` answers is dropped before leaving.
            () = async { let _ = shutdown.wait_for(|stop| *stop).await; } => {
                return leave(client, End::Shutdown).await;
            }
            () = sleep_until(expires) => {
                tracing::info!(broker = %shared.config.brokers[index].name, "mqtt: a new token");
                client.disconnect().await;
                return End::Token;
            }
            _ = status_tick.tick() => {
                let Some(view) = radio(&shared.queries).await else {
                    return leave(client, End::Shutdown).await;
                };
                if !still_there(Some(&view), &observer.key) {
                    return leave(client, End::Radio).await;
                }
                stats_said = view.stats.core.is_some();
                if let Err(e) = client.publish(&status_topic, status(true, Some(&view)).as_bytes(), true) {
                    return End::Failed(e.to_string());
                }
            }
            event = events.recv() => {
                match event {
                    Ok(Event::Radio) | Err(broadcast::error::RecvError::Lagged(_)) => {
                        let view = radio(&shared.queries).await;
                        if !still_there(view.as_ref(), &observer.key) {
                            return leave(client, End::Radio).await;
                        }
                        if let Some(view) = view.filter(|v| !stats_said && v.stats.core.is_some()) {
                            stats_said = true;
                            if let Err(e) = client.publish(&status_topic, status(true, Some(&view)).as_bytes(), true) {
                                return End::Failed(e.to_string());
                            }
                        }
                    }
                    Ok(_) => {}
                    Err(broadcast::error::RecvError::Closed) => {
                        return leave(client, End::Shutdown).await;
                    }
                }
            }
            push = pushes.recv() => {
                match push {
                    Ok(frame) => {
                        let now = chrono::Utc::now();
                        if let Some(packet) = message::packet(&frame, observer, now) {
                            if let Err(e) = client.publish(&packets_topic, packet.to_string().as_bytes(), false) {
                                return End::Failed(e.to_string());
                            }
                            if let Some(v) = shared.views.lock().unwrap().get_mut(index) {
                                v.packets += 1;
                                v.last_packet = Some(now.timestamp());
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        tracing::warn!(broker = %shared.config.brokers[index].name, missed = n, "mqtt: packets not published, too many at once");
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        return leave(client, End::Shutdown).await;
                    }
                }
            }
            next = client.next() => {
                if let Err(e) = next {
                    return End::Failed(e.to_string());
                }
            }
        }
    }
}

async fn sleep_until(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(
        brokers: &[&str],
        iata: Option<&str>,
        owner: Option<&str>,
    ) -> Result<Option<MqttConfig>> {
        let brokers: Vec<String> = brokers.iter().map(|b| (*b).to_owned()).collect();
        MqttConfig::new(&brokers, iata, owner.map(str::to_owned), None, false, 300)
    }

    #[test]
    fn no_brokers_is_no_mqtt() {
        assert!(config(&[], None, None).unwrap().is_none());
    }

    #[test]
    fn every_broker_needs_a_region() {
        assert!(config(&["mqtt://h"], None, None).is_err());
        assert!(
            config(&["mqtt://h?iata=GAL"], None, None)
                .unwrap()
                .is_some()
        );
        let c = config(&["mqtt://h", "mqtt://i?iata=mad"], Some("gal"), None)
            .unwrap()
            .unwrap();
        assert_eq!(c.iata.as_deref(), Some("GAL"));
        assert_eq!(c.brokers[1].iata.as_deref(), Some("MAD"));
    }

    #[test]
    fn the_owner_is_a_public_key() {
        assert!(config(&["mqtt://h"], Some("GAL"), Some("abc")).is_err());
        let key = "ab".repeat(32);
        assert!(config(&["mqtt://h"], Some("GAL"), Some(&key)).is_ok());
    }

    #[test]
    fn a_status_comes_no_oftener_than_every_half_minute() {
        let brokers = vec!["mqtt://h".to_owned()];
        let c = MqttConfig::new(&brokers, Some("GAL"), None, None, false, 5)
            .unwrap()
            .unwrap();
        assert_eq!(c.status_every, Duration::from_secs(30));
    }
}
