use std::path::PathBuf;

use clap::Parser;

use crate::core::{BackendType, CoreConfig, LogLevel};
use crate::node::state::{Backlog, Retention};

/// The version CI stamps on a release build, a plain number; `dev` for a
/// local build.
pub const VERSION: &str = match option_env!("CORESPLITTER_VERSION") {
    Some(version) => version,
    None => "dev",
};

/// The commit built, short (a `+` after it: with changes not committed),
/// when the build knew it.
pub const COMMIT: Option<&str> = option_env!("CORESPLITTER_COMMIT");

/// What the panel says it is: the release and its commit, or for a local
/// build the commit alone, which tells builds apart where `dev` does not.
pub fn version_said() -> String {
    match (VERSION, COMMIT) {
        ("dev", Some(commit)) => commit.to_owned(),
        (version, Some(commit)) => format!("{version} · {commit}"),
        (version, None) => version.to_owned(),
    }
}

#[derive(Parser, Debug)]
#[command(
    name = "coresplitter",
    version = VERSION,
    about = "MeshCore client multiplexer with cache"
)]
pub struct Cli {
    /// Serial port path (e.g., /dev/ttyUSB0)
    #[arg(long, short = 's', env = "CORESPLITTER_SERIAL_PORT")]
    pub serial: Option<String>,

    /// Serial baud rate
    #[arg(long, default_value = "115200", env = "CORESPLITTER_BAUD_RATE")]
    pub baud: u32,

    /// BLE device address (MAC or UUID)
    #[arg(long, short = 'b', env = "CORESPLITTER_BLE_ADDRESS")]
    pub ble: Option<String>,

    /// BLE pairing PIN
    #[arg(long, default_value = "123456", env = "CORESPLITTER_BLE_PIN")]
    pub ble_pin: String,

    /// TCP backend host (connect to remote radio/proxy)
    #[arg(long, short = 't', env = "CORESPLITTER_TCP_BACKEND_HOST")]
    pub tcp_backend_host: Option<String>,

    /// TCP backend port
    #[arg(
        long,
        short = 'p',
        default_value_t = 5000,
        env = "CORESPLITTER_TCP_BACKEND_PORT"
    )]
    pub tcp_backend_port: u16,

    /// TCP frontend bind address
    #[arg(
        long,
        default_value = "0.0.0.0",
        env = "CORESPLITTER_TCP_FRONTEND_HOST"
    )]
    pub tcp_frontend_host: String,

    /// TCP frontend port(s), comma separated. Clients are told apart by
    /// port and app name, so a second port lets two copies of the same
    /// app keep separate message histories.
    #[arg(
        long,
        default_value = "5000",
        value_delimiter = ',',
        num_args = 1..,
        env = "CORESPLITTER_TCP_FRONTEND_PORT"
    )]
    pub tcp_frontend_port: Vec<u16>,

    /// Data directory for the state database
    #[arg(long, default_value = "./data", env = "CORESPLITTER_DATA_DIR")]
    pub data_dir: PathBuf,

    /// Log level: off, error, warn, info, debug, verbose
    #[arg(long, default_value = "info", env = "CORESPLITTER_LOG_LEVEL")]
    pub log_level: String,

    /// JSON event logging
    #[arg(long, env = "CORESPLITTER_LOG_JSON")]
    pub json: bool,

    /// Record all raw radio RX payloads into the raw_rx database table
    #[arg(long, env = "CORESPLITTER_RECORD_RADIO_RX")]
    pub record_radio_rx: bool,

    /// Don't fetch the radio's queued messages while no client is connected
    #[arg(
        long = "no-drain-offline",
        action = clap::ArgAction::SetFalse,
        env = "CORESPLITTER_DRAIN_OFFLINE"
    )]
    pub drain_offline: bool,

    /// Days to keep stored messages (0 = forever)
    #[arg(
        long,
        default_value_t = 0,
        env = "CORESPLITTER_MESSAGES_RETENTION_DAYS"
    )]
    pub messages_retention_days: u32,

    /// Days to keep raw_rx recordings (0 = forever)
    #[arg(long, default_value_t = 7, env = "CORESPLITTER_RAW_RX_RETENTION_DAYS")]
    pub raw_rx_retention_days: u32,

    /// Days a contact may be missing from the radio before it is dropped
    /// from the cache (0 = never)
    #[arg(
        long,
        default_value_t = 0,
        env = "CORESPLITTER_CONTACTS_RETENTION_DAYS"
    )]
    pub contacts_retention_days: u32,

    /// Days a client may stay away before it is forgotten; if it comes
    /// back it is treated as new (0 = never)
    #[arg(
        long,
        default_value_t = 180,
        env = "CORESPLITTER_CLIENTS_RETENTION_DAYS"
    )]
    pub clients_retention_days: u32,

    /// Messages replayed to a client seen for the first time: 0 = none,
    /// N = the last N messages, Nh / Nd = those of the last N hours / days
    #[arg(long, default_value = "0", env = "CORESPLITTER_NEW_CLIENT_BACKLOG")]
    pub new_client_backlog: Backlog,

    /// Days to keep the panel's hourly figures: traffic, battery, airtime
    /// and noise, charted back to when they began (0 = forever)
    #[cfg(feature = "panel")]
    #[arg(long, default_value_t = 180, env = "CORESPLITTER_STATS_RETENTION_DAYS")]
    pub stats_retention_days: u32,

    /// Address of the web panel and its API. Only this machine by
    /// default: serving it anywhere else is a decision to make, not a
    /// default to inherit
    #[cfg(feature = "panel")]
    #[arg(
        long,
        default_value = "127.0.0.1:5080",
        env = "CORESPLITTER_PANEL_LISTEN"
    )]
    pub panel_listen: std::net::SocketAddr,

    /// A token the panel asks for, in its login page or in the
    /// X-Coresplitter-Token header. Without one the panel is open to
    /// whoever reaches it: leave it on localhost, or put a proxy with its
    /// own authentication in front
    #[cfg(feature = "panel")]
    #[arg(long, env = "CORESPLITTER_PANEL_TOKEN", hide_env_values = true)]
    pub panel_token: Option<String>,

    /// Do not serve the web panel, whatever the address and token given
    /// (the panel image sets an address of its own)
    #[cfg(feature = "panel")]
    #[arg(long, env = "CORESPLITTER_NO_PANEL")]
    pub no_panel: bool,

    /// MQTT brokers to publish what the radio hears to, comma separated,
    /// as a MeshCore observer: mqtt://, mqtts://, ws:// or wss:// URLs
    /// (user:password@host:port/path?options), or letsmesh-eu and
    /// letsmesh-us, which take the same options (letsmesh-eu?iata=VGO).
    /// See the MQTT section of the README
    #[cfg(feature = "mqtt")]
    #[arg(
        long,
        value_delimiter = ',',
        env = "CORESPLITTER_MQTT_BROKER",
        hide_env_values = true
    )]
    pub mqtt_broker: Vec<String>,

    /// The region the radio is in, for the topics: the IATA code of its
    /// nearest airport, as GAL or MAD, or whatever the broker asks for
    #[cfg(feature = "mqtt")]
    #[arg(long, env = "CORESPLITTER_MQTT_IATA")]
    pub mqtt_iata: Option<String>,

    /// The owner's public key, in the brokers' tokens
    #[cfg(feature = "mqtt")]
    #[arg(long, env = "CORESPLITTER_MQTT_OWNER")]
    pub mqtt_owner: Option<String>,

    /// The owner's email, in the brokers' tokens
    #[cfg(feature = "mqtt")]
    #[arg(long, env = "CORESPLITTER_MQTT_EMAIL")]
    pub mqtt_email: Option<String>,

    /// Publish the radio's position in its status, if it has one
    #[cfg(feature = "mqtt")]
    #[arg(long, env = "CORESPLITTER_MQTT_POSITION")]
    pub mqtt_position: bool,

    /// Seconds between the radio's statuses
    #[cfg(feature = "mqtt")]
    #[arg(long, default_value_t = 300, env = "CORESPLITTER_MQTT_STATUS_INTERVAL")]
    pub mqtt_status_interval: u64,
}

impl Cli {
    /// How to serve the panel, unless it is not to be served.
    #[cfg(feature = "panel")]
    pub fn panel_config(&self) -> Option<crate::panel::PanelConfig> {
        (!self.no_panel).then(|| crate::panel::PanelConfig {
            listen: self.panel_listen,
            token: self.panel_token.clone(),
        })
    }

    /// What to publish to MQTT, and where; nothing without brokers.
    #[cfg(feature = "mqtt")]
    pub fn mqtt_config(&self) -> anyhow::Result<Option<crate::mqtt::MqttConfig>> {
        crate::mqtt::MqttConfig::new(
            &self.mqtt_broker,
            self.mqtt_iata.as_deref(),
            self.mqtt_owner.clone(),
            self.mqtt_email.clone(),
            self.mqtt_position,
            self.mqtt_status_interval,
        )
    }

    pub fn into_config(self) -> CoreConfig {
        let backend_type = if self.serial.is_some() {
            BackendType::Serial
        } else if self.ble.is_some() {
            BackendType::Ble
        } else if self.tcp_backend_host.is_some() {
            BackendType::Tcp
        } else {
            BackendType::Serial
        };

        let event_log_level = match self.log_level.as_str() {
            "off" => LogLevel::Off,
            "verbose" => LogLevel::Verbose,
            _ => LogLevel::Summary,
        };

        #[cfg(feature = "mqtt")]
        let mqtt = !self.mqtt_broker.is_empty();
        #[cfg(not(feature = "mqtt"))]
        let mqtt = false;

        CoreConfig {
            poll_health: cfg!(feature = "panel") || mqtt,
            backend_type,
            serial_port: self.serial,
            serial_baud: self.baud,
            ble_address: self.ble,
            ble_pin: self.ble_pin,
            tcp_backend_host: self.tcp_backend_host,
            tcp_backend_port: self.tcp_backend_port,
            tcp_frontend_host: self.tcp_frontend_host,
            tcp_frontend_ports: self.tcp_frontend_port,
            data_dir: self.data_dir,
            event_log_level,
            event_log_json: self.json,
            record_radio_rx: self.record_radio_rx,
            drain_offline: self.drain_offline,
            retention: Retention {
                messages_days: self.messages_retention_days,
                raw_rx_days: self.raw_rx_retention_days,
                contacts_days: self.contacts_retention_days,
                clients_days: self.clients_retention_days,
                #[cfg(feature = "panel")]
                hours_days: self.stats_retention_days,
                #[cfg(not(feature = "panel"))]
                hours_days: 0,
            },
            new_client_backlog: self.new_client_backlog,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn drain_offline_is_on_unless_disabled() {
        let parse = |args: &[&str]| Cli::try_parse_from(args).unwrap().drain_offline;
        // SAFETY: the only test touching this variable.
        unsafe { std::env::remove_var("CORESPLITTER_DRAIN_OFFLINE") };
        assert!(parse(&["coresplitter"]));
        assert!(!parse(&["coresplitter", "--no-drain-offline"]));
        unsafe { std::env::set_var("CORESPLITTER_DRAIN_OFFLINE", "false") };
        assert!(!parse(&["coresplitter"]));
        unsafe { std::env::set_var("CORESPLITTER_DRAIN_OFFLINE", "true") };
        assert!(parse(&["coresplitter"]));
        unsafe { std::env::remove_var("CORESPLITTER_DRAIN_OFFLINE") };
    }
}

#[cfg(all(test, feature = "panel"))]
mod panel_tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Cli, clap::Error> {
        Cli::try_parse_from(["coresplitter"].iter().chain(args))
    }

    #[test]
    fn the_panel_is_served_on_localhost_by_default() {
        let panel = parse(&[]).unwrap().panel_config().unwrap();
        assert_eq!(panel.listen, "127.0.0.1:5080".parse().unwrap());
        assert_eq!(panel.token, None);
    }

    #[test]
    fn unless_told_not_to() {
        assert!(parse(&["--no-panel"]).unwrap().panel_config().is_none());
        // Even with an address given, as the panel image gives one.
        let cli = parse(&["--no-panel", "--panel-listen", "0.0.0.0:5080"]).unwrap();
        assert!(cli.panel_config().is_none());
    }
}
