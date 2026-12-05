//! The API's reference: Scalar's page, served whole from the binary.

use axum::Router;
use axum::http::header;
use axum::response::{Html, IntoResponse};
use axum::routing::get;
use utoipa::openapi::OpenApi;
use utoipa_scalar::Scalar;

use super::AppState;

/// Where the reference is served.
const DOCS_PATH: &str = "/api/docs";

/// Where the document behind it is served, for clients and code generators.
const OPENAPI_PATH: &str = "/api/openapi.json";

/// Where Scalar itself is served from, by version, so that a browser does
/// not keep the old one after an update.
const SCALAR_JS_PATH: &str = "/api/docs/scalar-1.86.2.js";

/// Scalar, compressed; see `assets/vendor/README.md`.
const SCALAR_JS_GZ: &[u8] = include_bytes!("../../assets/vendor/scalar-1.86.2/standalone.js.gz");

/// Scalar's page, in the panel's colours and under a bar of its own with the
/// way back to the panel. Scalar is told to ask nothing of the Internet: no
/// telemetry, no fonts of its own (`withDefaultFonts`), and no proxy for its
/// requests, which go to the same origin. Its own tools (an SDK, an AI to
/// ask) have nothing to do with the splitter, and go.
///
/// Scalar puts `light-mode` or `dark-mode` on the body, as the system is or
/// as its switch says; its colours are overridden on those, and the bar
/// takes them too, so it follows.
const SCALAR_HTML: &str = r##"<!doctype html>
<html lang="en">
  <head>
    <title>coresplitter API</title>
    <meta charset="utf-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1" />
    <link rel="icon" type="image/svg+xml" href="/favicon.svg" />
    <style>
      :root { --scalar-custom-header-height: 49px; }
      body.light-mode {
        --scalar-background-1: #ffffff;
        --scalar-background-2: #f4f5f7;
        --scalar-background-3: #eef0f3;
        --scalar-background-accent: #b3222816;
        --scalar-border-color: #dfe3e8;
        --scalar-color-1: #161b22;
        --scalar-color-2: #57606a;
        --scalar-color-3: #8b949e;
        --scalar-color-accent: #b32228;
      }
      body.dark-mode {
        --scalar-background-1: #0f1318;
        --scalar-background-2: #161c24;
        --scalar-background-3: #1f262f;
        --scalar-background-accent: #ff7e771c;
        --scalar-border-color: #1f262f;
        --scalar-color-1: #d3d9e0;
        --scalar-color-2: #a9b2bc;
        --scalar-color-3: #737d89;
        --scalar-color-accent: #ff7e77;
      }
      .ts-bar {
        position: sticky;
        top: 0;
        z-index: 1000;
        box-sizing: border-box;
        height: 49px;
        display: flex;
        align-items: center;
        gap: 8px;
        padding: 0 16px;
        background: var(--scalar-background-1);
        border-bottom: 1px solid var(--scalar-border-color);
        font: 13px/1 ui-monospace, "JetBrains Mono", "SFMono-Regular", Menlo, Consolas, monospace;
      }
      .ts-bar a {
        display: inline-flex;
        align-items: center;
        gap: 8px;
        height: 32px;
        padding: 0 10px;
        border-radius: 4px;
        color: var(--scalar-color-2);
        text-decoration: none;
        white-space: nowrap;
      }
      .ts-bar a:hover { background: var(--scalar-background-2); color: var(--scalar-color-1); }
      .ts-bar .brand { padding-left: 0; color: var(--scalar-color-1); font-weight: 700; }
      .ts-bar .brand:hover { background: none; }
      .ts-bar .brand img { width: 26px; height: 26px; }
      .ts-bar .tag {
        padding: 2px 6px;
        border-radius: 4px;
        background: var(--scalar-background-accent);
        color: var(--scalar-color-accent);
        font-size: 11px;
        font-weight: 700;
      }
      .ts-bar .gap { flex: 1; }
      .ts-bar .panel { color: var(--scalar-color-accent); font-weight: 700; }
    </style>
  </head>
  <body>
    <header class="ts-bar">
      <a class="brand" href="/"><img src="/favicon.svg" alt="" />coresplitter</a>
      <span class="tag">API</span>
      <span class="gap"></span>
      <a href="https://github.com/ogarcia/coresplitter">GitHub &#x2197;&#xFE0E;</a>
      <a class="panel" href="/">Panel</a>
    </header>
    <script id="api-reference" type="application/json" data-configuration='{"showDeveloperTools":"never","agent":{"disabled":true},"telemetry":false,"withDefaultFonts":false}'>$spec</script>
    <script src="/api/docs/scalar-1.86.2.js"></script>
  </body>
</html>
"##;

/// The reference, the document behind it and Scalar. All open, even with a
/// token: they tell how to ask, not what the splitter knows.
pub fn router(reference: OpenApi) -> Router<AppState> {
    let spec = serde_json::to_string(&reference).expect("the reference serializes");
    let page = Scalar::new(reference).custom_html(SCALAR_HTML).to_html();
    Router::new()
        .route(DOCS_PATH, get(move || async move { Html(page) }))
        .route(
            OPENAPI_PATH,
            get(move || async move { ([(header::CONTENT_TYPE, "application/json")], spec) }),
        )
        .route(SCALAR_JS_PATH, get(scalar_js))
}

/// Scalar as it is stored: every browser takes gzip. It changes only with
/// version in its path, so a browser may keep it for a day.
async fn scalar_js() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "text/javascript; charset=utf-8"),
            (header::CONTENT_ENCODING, "gzip"),
            (header::CACHE_CONTROL, "public, max-age=86400"),
        ],
        SCALAR_JS_GZ,
    )
}
