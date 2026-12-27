//! The web panel: what the splitter knows, over an HTTP API documented with
//! OpenAPI, and the pages on top. Only built with `--features panel`; then
//! served unless `--no-panel`, on 127.0.0.1:5080 unless `--panel-listen`.
//!
//! The panel never touches the core's state: it asks the core, which
//! answers from its own loop, and reads the database. Anything that changes
//! something will go through the core too, so that its copy of the
//! database never goes stale.

mod api;
mod auth;
mod docs;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use askama::Template;
use axum::extract::{FromRef, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Form, Router};
use serde::Deserialize;
use tokio::net::TcpListener;
use tokio::sync::{broadcast, mpsc, watch};
use utoipa::openapi::security::{ApiKey, ApiKeyValue, SecurityScheme};
use utoipa::{Modify, OpenApi};
use utoipa_axum::router::OpenApiRouter;

use crate::core::{Event, Query};
use crate::node::state::NodeState;
use auth::Auth;

/// Where the API lives.
const API_V1: &str = "/api/v1";

/// How long a wrong token waits for its answer, to slow down guessing.
const WRONG_TOKEN_DELAY: Duration = Duration::from_secs(1);

const FAVICON: &str = include_str!("../../assets/coresplitter-icon.svg");
const CSS: &str = include_str!("static/panel.css");
const JS: &str = include_str!("static/panel.js");

#[derive(OpenApi)]
#[openapi(
    info(
        title = "coresplitter",
        description = "What the splitter knows: the MeshCore radio it fans out, \
            the apps connected to it, the contacts and channels it caches and \
            the messages it keeps for the apps that were away.\n\nIf the \
            splitter was given a token (`--panel-token`), every request under \
            `/api/v1` needs it, in the `X-Coresplitter-Token` header or in the \
            cookie the panel's login page leaves.",
        license(name = "GPL-3.0", identifier = "GPL-3.0"),
    ),
    modifiers(&TokenScheme),
    tags(
        (name = "meta", description = "What is answering"),
        (name = "radio", description = "The physical radio"),
        (name = "clients", description = "The apps, by frontend port and name"),
        (name = "contacts", description = "The radio's contacts"),
        (name = "channels", description = "The radio's channels"),
        (name = "messages", description = "The messages kept for the apps"),
        (name = "events", description = "What changes, as it changes"),
        (name = "database", description = "The splitter's own database"),
        (name = "traffic", description = "What went through, kept in memory; its hourly figures, in the database too"),
        (name = "activity", description = "What the splitter did, kept in memory"),
        (name = "mqtt", description = "The MQTT brokers the radio publishes what it hears to"),
    ),
    components(schemas(api::ApiError)),
)]
struct Reference;

/// The token, as Scalar's "Authentication" box asks for it.
struct TokenScheme;

impl Modify for TokenScheme {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        let components = openapi.components.get_or_insert_with(Default::default);
        components.add_security_scheme(
            "token",
            SecurityScheme::ApiKey(ApiKey::Header(ApiKeyValue::new(auth::TOKEN_HEADER))),
        );
    }
}

/// How the panel is served.
pub struct PanelConfig {
    pub listen: SocketAddr,
    pub token: Option<String>,
}

/// What every handler can reach.
#[derive(Clone)]
pub struct AppState {
    auth: Auth,
    queries: mpsc::UnboundedSender<Query>,
    events: broadcast::Sender<Event>,
    state: Arc<NodeState>,
    /// The frontend ports the splitter listens on.
    ports: Arc<[u16]>,
    /// What the splitter logged.
    activity: &'static crate::activity::Activity,
    /// The MQTT brokers, as their tasks say they are.
    mqtt: MqttSource,
}

/// Where the panel reads the MQTT brokers from: their tasks, when this
/// build has them and brokers were given.
#[cfg(feature = "mqtt")]
pub type MqttSource = Option<crate::mqtt::Brokers>;
#[cfg(not(feature = "mqtt"))]
pub type MqttSource = ();

impl FromRef<AppState> for Auth {
    fn from_ref(state: &AppState) -> Self {
        state.auth.clone()
    }
}

/// Bind the panel's address, so that a wrong one stops the splitter before
/// it starts, then serve it until shutdown.
pub async fn start(
    config: PanelConfig,
    queries: mpsc::UnboundedSender<Query>,
    events: broadcast::Sender<Event>,
    state: Arc<NodeState>,
    ports: Vec<u16>,
    mqtt: MqttSource,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<()> {
    let listener = TcpListener::bind(config.listen)
        .await
        .with_context(|| format!("failed to listen for the panel on {}", config.listen))?;
    let auth = Auth::new(config.token);
    if !auth.required() && !config.listen.ip().is_loopback() {
        tracing::warn!(
            addr = %config.listen,
            "panel open to the network without a token; give one with \
             --panel-token or put a proxy with authentication in front"
        );
    }
    tracing::info!(addr = %config.listen, token = auth.required(), "panel listening");
    let app = router(AppState {
        auth,
        queries,
        events,
        state,
        ports: ports.into(),
        activity: crate::activity::Activity::global(),
        mqtt,
    });
    tokio::spawn(async move {
        let served = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.wait_for(|stop| *stop).await;
            })
            .await;
        if let Err(e) = served {
            tracing::error!(error = %e, "panel failed");
        }
    });
    Ok(())
}

/// Every route the panel answers.
fn router(state: AppState) -> Router {
    let guarded = api::router().layer(axum::middleware::from_fn_with_state(
        state.auth.clone(),
        auth::check,
    ));
    let (v1, mut reference) = OpenApiRouter::with_openapi(Reference::openapi())
        .nest(API_V1, guarded)
        .split_for_parts();
    // Cargo's would be 0.0.0: the crate has no version, CI numbers releases.
    reference.info.version = crate::cli::VERSION.to_owned();

    Router::new()
        .merge(v1)
        .merge(docs::router(reference))
        .route("/", get(index))
        .route("/login", get(login_page).post(login))
        .route("/logout", post(logout))
        .route("/favicon.svg", get(favicon))
        .route("/panel.css", get(css))
        .route("/panel.js", get(js))
        .with_state(state)
}

#[derive(Template)]
#[template(path = "login.html")]
struct LoginPage {
    version: String,
    wrong: bool,
}

fn login_html(wrong: bool) -> Html<String> {
    let page = LoginPage {
        version: crate::cli::version_said(),
        wrong,
    };
    Html(page.render().unwrap_or_default())
}

#[derive(Template)]
#[template(path = "panel.html")]
struct PanelPage {
    version: String,
    /// Whether there is a token, so a way to log out.
    token: bool,
}

/// The panel, or the login page when it asks for a token not given yet.
async fn index(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if state.auth.allows_request(&headers) {
        let page = PanelPage {
            version: crate::cli::version_said(),
            token: state.auth.required(),
        };
        Html(page.render().unwrap_or_default()).into_response()
    } else {
        login_html(false).into_response()
    }
}

async fn login_page(State(state): State<AppState>) -> Response {
    if state.auth.required() {
        login_html(false).into_response()
    } else {
        Redirect::to("/").into_response()
    }
}

#[derive(Deserialize)]
struct LoginForm {
    token: String,
}

async fn login(State(state): State<AppState>, Form(form): Form<LoginForm>) -> Response {
    let Some(cookie) = state.auth.login_cookie() else {
        return Redirect::to("/").into_response();
    };
    if state.auth.allows(Some(form.token.as_bytes())) {
        ([(header::SET_COOKIE, cookie)], Redirect::to("/")).into_response()
    } else {
        tokio::time::sleep(WRONG_TOKEN_DELAY).await;
        (StatusCode::UNAUTHORIZED, login_html(true)).into_response()
    }
}

async fn logout() -> Response {
    (
        [(header::SET_COOKIE, auth::logout_cookie())],
        Redirect::to("/"),
    )
        .into_response()
}

async fn favicon() -> impl IntoResponse {
    ([(header::CONTENT_TYPE, "image/svg+xml")], FAVICON)
}

async fn css() -> impl IntoResponse {
    ([(header::CONTENT_TYPE, "text/css; charset=utf-8")], CSS)
}

async fn js() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
        JS,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::{ConnectionView, RadioState, RadioView};
    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    /// The SELF_INFO a radio called Base answers with.
    fn self_info() -> Vec<u8> {
        let mut f = vec![0x05, 1, 22, 22];
        f.extend([0xab; 32]);
        f.extend([0; 8]); // no position
        f.extend([0, 0, 0, 0]);
        f.extend(869_618u32.to_le_bytes());
        f.extend(62_500u32.to_le_bytes());
        f.extend([8, 8]);
        f.extend(b"Base");
        f
    }

    /// A core that answers like one with a radio up and one app connected.
    fn fake_core() -> mpsc::UnboundedSender<Query> {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut traffic = crate::traffic::Traffic::new();
        let origin = || crate::traffic::Origin::App {
            port: 5001,
            app: Some("phone".into()),
        };
        let poll = traffic.command(origin, &[0x14]);
        traffic.settle(poll, crate::traffic::Outcome::Ok);
        traffic.radio_frame(&[0x0C, 0x10, 0x0F]);
        // An advert heard straight from its sender.
        let mut heard = vec![0x88, 24, (-70i8).cast_unsigned(), (0x04 << 2) | 0x01, 0];
        heard.extend([0xaa; 40]);
        traffic.radio_frame(&heard);
        tokio::spawn(async move {
            while let Some(query) = rx.recv().await {
                match query {
                    Query::Radio(reply) => {
                        let _ = reply.send(RadioView {
                            backend: "tcp radio:5000".into(),
                            state: RadioState::Up,
                            last_error: None,
                            next_attempt: None,
                            up_since: Some(1_700_000_000),
                            losses: 2,
                            self_info: crate::protocol::info::SelfInfo::parse(&self_info()),
                            device_info: None,
                            battery: None,
                            clock: Some((1_700_000_100, 1_699_999_940)),
                            room: crate::core::ContactsRoom {
                                autoadd: Some((0b0_0101, 3)),
                                held: Some(
                                    (0..350u16)
                                        .map(|n| {
                                            let mut k = [0; 32];
                                            k[..2].copy_from_slice(&n.to_le_bytes());
                                            k
                                        })
                                        .collect(),
                                ),
                                full: Some((1_700_000_050, [[7; 32]].into())),
                                ..Default::default()
                            },
                            stats: crate::core::KeptStats::default(),
                            in_flight: Some("GET_CONTACTS".into()),
                            waiting: 1,
                        });
                    }
                    Query::Connections(reply) => {
                        let _ = reply.send(vec![
                            ConnectionView {
                                id: 7,
                                port: 5001,
                                peer: "192.168.1.20:40000".parse().unwrap(),
                                connected_at: 1_700_000_100,
                                app: Some("phone".into()),
                                missed: 3,
                            },
                            ConnectionView {
                                id: 8,
                                port: 5000,
                                peer: "192.168.1.21:40001".parse().unwrap(),
                                connected_at: 1_700_000_200,
                                app: None,
                                missed: 0,
                            },
                        ]);
                    }
                    Query::Frames(filter, reply) => {
                        let _ = reply.send(traffic.frames(&filter));
                    }
                    Query::Frame(seq, reply) => {
                        let _ = reply.send(traffic.frame(seq));
                    }
                    Query::Stats(reply) => {
                        let _ = reply.send(traffic.stats());
                    }
                    Query::Health(reply) => {
                        let _ = reply.send(traffic.health());
                    }
                    Query::Hours(reply) => {
                        let _ = reply.send(traffic.hours_now());
                    }
                    Query::Command(command, reply) => {
                        // Its radio goes down on a reboot: the next one is refused.
                        let _ = reply.send(if command == crate::core::Command::Reboot {
                            Err(crate::core::CommandError::RadioDown)
                        } else {
                            Ok(())
                        });
                    }
                    Query::Cli(line, reply) => {
                        // Its console knows `ver`, refuses `lock` and says
                        // nothing to `reboot`; `down` finds no radio.
                        use crate::core::CliAnswer;
                        if line == "down" {
                            let _ = reply.send(Err(crate::core::CommandError::RadioDown));
                            continue;
                        }
                        let (tx, rx) = tokio::sync::oneshot::channel();
                        let _ = tx.send(match line.as_str() {
                            "ver" => CliAnswer::Reply("v1.18.0".into()),
                            "lock" => CliAnswer::Refused(1),
                            "reboot" => CliAnswer::Silent,
                            _ => CliAnswer::Lost,
                        });
                        let _ = reply.send(Ok(rx));
                    }
                    Query::Sign(_, reply) => {
                        let _ = reply.send(Err(crate::core::SignError::RadioDown));
                    }
                }
            }
        });
        tx
    }

    async fn state() -> Arc<NodeState> {
        Arc::new(NodeState::open(":memory:").await.unwrap())
    }

    async fn app(token: Option<&str>) -> Router {
        router(AppState {
            auth: Auth::new(token.map(str::to_owned)),
            queries: fake_core(),
            events: broadcast::channel(16).0,
            state: state().await,
            ports: vec![5000, 5001].into(),
            activity: crate::activity::Activity::global(),
            mqtt: Default::default(),
        })
    }

    async fn ask(app: Router, request: Request<Body>) -> (StatusCode, HeaderMap, Vec<u8>) {
        let response = app.oneshot(request).await.unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, headers, body.to_vec())
    }

    fn get(path: &str) -> Request<Body> {
        Request::get(path).body(Body::empty()).unwrap()
    }

    fn json(body: &[u8]) -> serde_json::Value {
        serde_json::from_slice(body).unwrap()
    }

    #[tokio::test]
    async fn without_a_token_the_api_is_open() {
        let (status, _, body) = ask(app(None).await, get("/api/v1/radio")).await;
        assert_eq!(status, StatusCode::OK);
        let radio = json(&body);
        assert_eq!(radio["state"], "up");
        assert_eq!(radio["self"]["name"], "Base");
        assert_eq!(radio["self"]["frequency"], 869.618);
        assert_eq!(radio["queue"]["in_flight"], "GET_CONTACTS");
        // 160 s behind the splitter.
        assert_eq!(radio["clock"]["ahead"], -160);
        assert_eq!(radio["clock"]["time"], 1_699_999_940);
        let contacts = &radio["contacts"];
        assert_eq!(contacts["autoadd"]["overwrite_oldest"], true);
        assert_eq!(contacts["autoadd"]["chat"], false);
        assert_eq!(contacts["autoadd"]["repeater"], true);
        assert_eq!(contacts["autoadd"]["max_hops"], 3);
        assert_eq!(contacts["on_radio"], 350);
        assert_eq!(contacts["full"]["left_out"], 1);
        assert_eq!(contacts["replaced"], serde_json::json!([]));
    }

    #[tokio::test]
    async fn with_one_it_is_asked_for() {
        let (status, _, body) = ask(app(Some("s3cret")).await, get("/api/v1/radio")).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(body, br#"{"error":"unauthorized"}"#);

        let request = Request::get("/api/v1/radio")
            .header(auth::TOKEN_HEADER, "s3cret")
            .body(Body::empty())
            .unwrap();
        let (status, _, _) = ask(app(Some("s3cret")).await, request).await;
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn the_reference_needs_none() {
        let app = app(Some("s3cret")).await;
        let (status, _, body) = ask(app.clone(), get("/api/openapi.json")).await;
        assert_eq!(status, StatusCode::OK);
        let spec = json(&body);
        assert!(spec["paths"]["/api/v1/radio"].is_object());
        assert!(spec["components"]["securitySchemes"]["token"].is_object());
        assert_eq!(spec["info"]["version"], crate::cli::VERSION);

        let (status, _, body) = ask(app, get("/api/docs")).await;
        assert_eq!(status, StatusCode::OK);
        let page = String::from_utf8(body).unwrap();
        assert!(
            !page.contains("cdn."),
            "the reference must not need the Internet"
        );
    }

    #[tokio::test]
    async fn the_login_page_leaves_a_cookie_that_lets_in() {
        let app = app(Some("s3cret")).await;
        let (status, _, body) = ask(app.clone(), get("/")).await;
        assert_eq!(status, StatusCode::OK);
        assert!(String::from_utf8(body).unwrap().contains("name=\"token\""));

        let login = |token: &str| {
            Request::post("/login")
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(Body::from(format!("token={token}")))
                .unwrap()
        };
        let (status, headers, _) = ask(app.clone(), login("wrong")).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(headers.get(header::SET_COOKIE).is_none());

        let (status, headers, _) = ask(app.clone(), login("s3cret")).await;
        assert_eq!(status, StatusCode::SEE_OTHER);
        let cookie = headers[header::SET_COOKIE].to_str().unwrap();
        assert!(cookie.starts_with("coresplitter_token="));
        let pair = cookie.split(';').next().unwrap();

        let request = Request::get("/api/v1/version")
            .header(header::COOKIE, pair)
            .body(Body::empty())
            .unwrap();
        let (status, _, _) = ask(app, request).await;
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn clients_join_the_database_and_the_connections() {
        let (_, _, body) = ask(app(None).await, get("/api/v1/clients")).await;
        let clients = json(&body);
        assert_eq!(clients["ports"], serde_json::json!([5000, 5001]));
        let apps = clients["apps"].as_array().unwrap();
        assert_eq!(apps.len(), 1);
        assert_eq!(apps[0]["app"], "phone");
        assert_eq!(apps[0]["missed"], 3);
        assert_eq!(apps[0]["connections"][0]["peer"], "192.168.1.20:40000");
        assert_eq!(clients["anonymous"][0]["port"], 5000);
    }

    #[tokio::test]
    async fn the_page_is_the_panel_or_the_login() {
        let (_, _, body) = ask(app(None).await, get("/")).await;
        let page = String::from_utf8(body).unwrap();
        assert!(page.contains("/panel.js"));
        assert!(!page.contains("log out"), "no token, nothing to log out of");

        let (_, _, body) = ask(app(Some("s3cret")).await, get("/")).await;
        let page = String::from_utf8(body).unwrap();
        assert!(!page.contains("/panel.js"));
        assert!(page.contains("name=\"token\""));
    }

    #[tokio::test]
    async fn the_event_stream_starts_with_a_resync_then_follows_the_core() {
        let events = broadcast::channel(16).0;
        let app = router(AppState {
            auth: Auth::new(None),
            queries: fake_core(),
            events: events.clone(),
            state: state().await,
            ports: vec![5000].into(),
            activity: crate::activity::Activity::global(),
            mqtt: Default::default(),
        });
        let response = app.oneshot(get("/api/v1/events")).await.unwrap();
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "text/event-stream"
        );
        let mut body = response.into_body();
        let mut next = async || {
            let frame = body.frame().await.unwrap().unwrap();
            String::from_utf8(frame.into_data().unwrap().to_vec()).unwrap()
        };
        assert!(next().await.starts_with("event: resync\n"));
        events.send(Event::Message(5)).unwrap();
        assert_eq!(next().await, "event: message\ndata: {\"id\":5}\n\n");
        events.send(Event::Contacts).unwrap();
        assert!(next().await.starts_with("event: contacts\n"));
    }

    #[tokio::test]
    async fn a_core_that_does_not_answer_is_a_503() {
        let (tx, rx) = mpsc::unbounded_channel();
        drop(rx);
        let app = router(AppState {
            auth: Auth::new(None),
            queries: tx,
            events: broadcast::channel(16).0,
            state: state().await,
            ports: vec![5000].into(),
            activity: crate::activity::Activity::global(),
            mqtt: Default::default(),
        });
        let (status, _, body) = ask(app, get("/api/v1/radio")).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body, br#"{"error":"core_unavailable"}"#);
    }

    #[tokio::test]
    async fn the_database_says_what_it_holds() {
        let (status, _, body) = ask(app(None).await, get("/api/v1/database")).await;
        assert_eq!(status, StatusCode::OK);
        let db = json(&body);
        assert_eq!(db["messages"], 0);
        assert!(db["size"].as_i64().unwrap() > 0);
        let (status, _, body) = ask(app(None).await, get("/api/v1/messages")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json(&body), serde_json::json!([]));
    }

    #[tokio::test]
    async fn the_activity_log_is_read_newest_first() {
        use tracing_subscriber::prelude::*;
        let activity: &'static crate::activity::Activity = Box::leak(Box::default());
        let subscriber = tracing_subscriber::registry().with(crate::activity::Layer(activity));
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(port = 5000, "client connected");
            tracing::warn!("radio lost");
            tracing::info!("radio ready");
        });
        let app = router(AppState {
            auth: Auth::new(None),
            queries: fake_core(),
            events: broadcast::channel(16).0,
            state: state().await,
            ports: vec![5000].into(),
            activity,
            mqtt: Default::default(),
        });
        let (_, _, body) = ask(app.clone(), get("/api/v1/activity")).await;
        let all = json(&body);
        assert_eq!(all[0]["message"], "radio ready");
        assert_eq!(all[2]["fields"][0]["key"], "port");
        let (_, _, body) = ask(app.clone(), get("/api/v1/activity?level=warn")).await;
        assert_eq!(json(&body).as_array().unwrap().len(), 1);
        let (_, _, body) = ask(app, get("/api/v1/activity?after=2")).await;
        assert_eq!(json(&body)[0]["seq"], 3);
    }

    #[tokio::test]
    async fn the_traffic_log_filters_and_opens_its_frames() {
        let app = app(None).await;
        let (_, _, body) = ask(app.clone(), get("/api/v1/frames")).await;
        let all = json(&body);
        assert_eq!(all.as_array().unwrap().len(), 3);
        assert_eq!(all[2]["origin"]["app"], "phone");
        assert_eq!(all[2]["outcome"]["kind"], "ok");

        let (_, _, body) = ask(app.clone(), get("/api/v1/frames?heard=true")).await;
        let heard = json(&body);
        assert_eq!(heard.as_array().unwrap().len(), 1);
        assert_eq!(heard[0]["heard"]["payload_type"], "ADVERT");
        assert_eq!(heard[0]["heard"]["snr"], 6.0);

        let (_, _, body) = ask(app.clone(), get("/api/v1/frames?code=0x0c")).await;
        assert_eq!(json(&body)[0]["seq"], 2);
        let (status, _, _) = ask(app.clone(), get("/api/v1/frames?party=nobody")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (_, _, body) = ask(app.clone(), get("/api/v1/frames/3")).await;
        let opened = json(&body);
        assert_eq!(opened["payload"], "aa".repeat(40));
        assert!(opened["bytes"].as_str().unwrap().starts_with("8818ba"));
        let (_, _, body) = ask(app.clone(), get("/api/v1/frames/2")).await;
        let battery = json(&body);
        assert!(
            battery["fields"]
                .as_array()
                .unwrap()
                .iter()
                .any(|f| f["value"] == "3856")
        );
        let (status, _, _) = ask(app.clone(), get("/api/v1/frames/99")).await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let (_, _, body) = ask(app, get("/api/v1/stats")).await;
        let stats = json(&body);
        assert_eq!(stats["counts"]["from_apps"], 1);
        assert_eq!(stats["heard"]["packets"], 1);
        assert_eq!(stats["hourly"].as_array().unwrap().len(), 24);
    }

    #[tokio::test]
    async fn the_history_counts_to_this_very_moment() {
        let app = app(None).await;
        let (status, _, body) = ask(app.clone(), get("/api/v1/stats/history")).await;
        assert_eq!(status, StatusCode::OK);
        let history = json(&body);
        assert_eq!(history["steps"].as_array().unwrap().len(), 1);
        assert_eq!(history["steps"][0]["heard"], 1);
        let (status, _, _) = ask(app.clone(), get("/api/v1/stats/history?step=1800")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (status, headers, body) = ask(app, get("/api/v1/stats/history.csv")).await;
        assert_eq!(status, StatusCode::OK);
        assert!(
            headers[header::CONTENT_DISPOSITION]
                .to_str()
                .unwrap()
                .contains("coresplitter-hours-")
        );
        let csv = String::from_utf8(body).unwrap();
        assert!(csv.starts_with("start,heard,sent,battery,"));
        assert_eq!(csv.lines().count(), 2);
    }

    fn send(method: &str, path: &str) -> Request<Body> {
        Request::builder()
            .method(method)
            .uri(path)
            .body(Body::empty())
            .unwrap()
    }

    #[tokio::test]
    async fn commands_go_to_the_core_and_its_refusals_come_back() {
        let app = app(None).await;
        let key = "ab".repeat(32);
        for (method, path) in [
            ("POST", "/api/v1/radio/resync".to_owned()),
            ("POST", "/api/v1/radio/time".to_owned()),
            ("POST", "/api/v1/radio/advert?flood=false".to_owned()),
            ("DELETE", format!("/api/v1/contacts/{key}")),
            ("POST", format!("/api/v1/contacts/{key}/reset-path")),
        ] {
            let (status, _, _) = ask(app.clone(), send(method, &path)).await;
            assert_eq!(status, StatusCode::ACCEPTED, "{method} {path}");
        }
        let (status, _, body) = ask(app.clone(), send("POST", "/api/v1/radio/reboot")).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body, br#"{"error":"radio_down"}"#);
        let (status, _, _) = ask(app, send("DELETE", "/api/v1/contacts/abcd")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    fn cli(line: &str) -> Request<Body> {
        Request::builder()
            .method("POST")
            .uri("/api/v1/radio/cli")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(serde_json::json!({ "line": line }).to_string()))
            .unwrap()
    }

    #[tokio::test]
    async fn a_console_line_comes_back_with_what_the_radio_said() {
        let app = app(None).await;
        for (line, said) in [
            ("  ver ", r#"{"outcome":"reply","text":"v1.18.0"}"#),
            ("lock", r#"{"outcome":"refused","code":1}"#),
            ("reboot", r#"{"outcome":"silent"}"#),
            ("gone", r#"{"outcome":"lost"}"#),
        ] {
            let (status, _, body) = ask(app.clone(), cli(line)).await;
            assert_eq!(status, StatusCode::OK, "{line}");
            assert_eq!(String::from_utf8(body).unwrap(), said, "{line}");
        }
        let (status, _, body) = ask(app.clone(), cli("down")).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body, br#"{"error":"radio_down"}"#);
        for line in ["", "   ", "get name\nreboot", &"x".repeat(161)] {
            let (status, _, body) = ask(app.clone(), cli(line)).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{line:?}");
            assert_eq!(body, br#"{"error":"bad_line"}"#);
        }
    }

    #[tokio::test]
    async fn the_radio_is_shared_as_the_apps_add_a_contact() {
        let (status, _, body) = ask(app(None).await, get("/api/v1/radio/share")).await;
        assert_eq!(status, StatusCode::OK);
        let share = json(&body);
        assert_eq!(
            share["url"],
            format!(
                "meshcore://contact/add?name=Base&public_key={}&type=1",
                "ab".repeat(32)
            )
        );
        assert!(share["svg"].as_str().unwrap().contains("<svg"));
        let unknown = format!("/api/v1/contacts/{}/share", "cd".repeat(32));
        let (status, _, _) = ask(app(None).await, get(&unknown)).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn the_database_can_be_trimmed_and_copied() {
        let app = app(None).await;
        let (status, _, body) =
            ask(app.clone(), send("DELETE", "/api/v1/messages?channel=1")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json(&body)["deleted"], 0);
        let (status, _, _) = ask(app.clone(), send("DELETE", "/api/v1/clients/5000/nobody")).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _, body) = ask(app.clone(), send("POST", "/api/v1/database/vacuum")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json(&body)["free"], 0);
        let (status, headers, body) = ask(app, get("/api/v1/database/backup")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers[header::CONTENT_TYPE], "application/vnd.sqlite3");
        assert!(body.starts_with(b"SQLite format 3"));
    }
}
