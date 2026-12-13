//! What went through the splitter, for the panel: the last frames between
//! the apps (and the splitter itself) and the radio, with what became of
//! each command; the packets the radio says it heard (LOG_RX_DATA);
//! counters since the start; and the radio's health as the splitter asks
//! it now and then. All in memory, gone on a restart, but for the hourly
//! figures, which the core also keeps in the database and starts from.
//! Kept only in a build with the panel: without it the core records
//! nothing.

#[cfg(feature = "panel")]
pub use imp::*;
#[cfg(not(feature = "panel"))]
pub use stub::*;

/// Who sent a frame to the radio.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "panel", derive(serde::Serialize, utoipa::ToSchema))]
#[cfg_attr(feature = "panel", serde(tag = "kind", rename_all = "snake_case"))]
#[cfg_attr(not(feature = "panel"), allow(dead_code))]
pub enum Origin {
    /// An app, on this frontend port; its name once it said it.
    App { port: u16, app: Option<String> },
    /// The splitter itself: its sync, its drain, its health polls.
    Splitter,
    /// The panel: its radio commands.
    Panel,
}

/// Where a frame from the radio went.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "panel", derive(serde::Serialize, utoipa::ToSchema))]
#[cfg_attr(feature = "panel", serde(tag = "kind", rename_all = "snake_case"))]
#[cfg_attr(not(feature = "panel"), allow(dead_code))]
pub enum Delivery {
    /// The app that asked.
    App { port: u16, app: Option<String> },
    /// Every app connected: a push, or a message.
    Everybody,
    /// The splitter itself, which asked.
    Splitter,
    /// The panel, which asked.
    Panel,
    /// Nobody: a late answer, or one nobody waits for.
    Nobody,
}

/// What became of a command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "panel", derive(serde::Serialize, utoipa::ToSchema))]
#[cfg_attr(feature = "panel", serde(tag = "kind", rename_all = "snake_case"))]
#[cfg_attr(not(feature = "panel"), allow(dead_code))]
pub enum Outcome {
    /// Answered by the splitter from its cache: the radio never saw it.
    Cached,
    /// The radio answered it.
    Ok,
    /// The radio took a packet to send for it (SENT, or an advert's OK).
    Sent,
    /// The radio refused it, with this error code.
    Error { code: u8 },
    /// The radio did not answer in time.
    Timeout,
    /// It never reached the radio: the link was down, or its app left
    /// while it waited its turn.
    Dropped,
}

#[cfg(not(feature = "panel"))]
mod stub {
    use super::{Delivery, Origin, Outcome};
    use crate::protocol::info::{Battery, Stats};

    /// Records nothing: there is no panel to show it.
    #[derive(Default)]
    pub struct Traffic;

    impl Traffic {
        pub fn new() -> Self {
            Self
        }

        #[inline]
        pub fn command(&mut self, _: impl FnOnce() -> Origin, _: &[u8]) -> Option<u64> {
            None
        }

        #[inline]
        pub fn radio_frame(&mut self, _: &[u8]) -> Option<u64> {
            None
        }

        #[inline]
        pub fn delivered(&mut self, _: Option<u64>, _: impl FnOnce() -> Delivery) {}

        #[inline]
        pub fn reply_to(&mut self, _: Option<u64>, _: Option<u64>) -> bool {
            false
        }

        #[inline]
        pub fn settle(&mut self, _: Option<u64>, _: Outcome) {}

        #[inline]
        pub fn begin_sample(&mut self) {}

        #[inline]
        pub fn battery(&mut self, _: Battery) {}

        #[inline]
        pub fn radio_stats(&mut self, _: Stats) {}
    }
}

#[cfg(feature = "panel")]
mod imp {
    use std::collections::{BTreeMap, VecDeque};

    use serde::Serialize;
    use utoipa::ToSchema;

    use super::{Delivery, Origin, Outcome};
    pub use crate::node::state::HourRow;
    use crate::protocol::decode::{
        decode_command_payload, decode_response_payload, format_decoded,
    };
    use crate::protocol::info::{Battery, Heard, Stats as RadioStats};
    use crate::protocol::types::{CommandCode, ResponseCode};

    /// Frames the log keeps.
    pub const LOG_MAX: usize = 2000;
    /// Health samples kept: a day's worth at the pace they are taken.
    const HEALTH_MAX: usize = 720;
    /// Hours the histogram covers.
    const HOURS: i64 = 24;
    /// Hops the histogram tells apart: from none to 64, the most a MeshCore
    /// path holds; the last counts those and more.
    const HOPS: usize = 65;

    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ToSchema)]
    #[serde(rename_all = "snake_case")]
    pub enum Direction {
        ToRadio,
        FromRadio,
    }

    /// A packet the radio heard, from its LOG_RX_DATA.
    #[derive(Debug, Clone, Serialize, ToSchema)]
    pub struct HeardPacket {
        /// dB and dBm it was heard at.
        pub snr: f32,
        pub rssi: i8,
        /// `flood`, `direct`, `transport_flood` or `transport_direct`.
        pub route: String,
        /// What it carries: `TXT_MSG`, `ADVERT`, `GRP_TXT`...
        pub payload_type: String,
        /// Hops it came through; 0 heard from its sender.
        pub hops: usize,
        /// Those hops, each the first bytes of a repeater's key, in hex.
        pub path: Vec<String>,
        /// Bytes of payload.
        pub size: usize,
    }

    #[derive(Debug, Clone, Serialize, ToSchema)]
    pub struct Frame {
        /// Its place in the log: grows by one with every frame.
        pub seq: u64,
        /// Unix time in milliseconds the splitter saw it at.
        pub at: i64,
        pub direction: Direction,
        pub code: u8,
        /// As the protocol names it: `CMD_SEND_TXT_MSG`, `SENT`...
        pub name: String,
        /// Its fields, decoded, in a line.
        pub summary: String,
        /// Bytes, its code included.
        pub size: usize,
        /// To the radio: who sent it.
        pub origin: Option<Origin>,
        /// From the radio: where it went.
        pub delivery: Option<Delivery>,
        /// To the radio: what became of it, once known.
        pub outcome: Option<Outcome>,
        /// A LOG_RX_DATA: the packet heard.
        pub heard: Option<HeardPacket>,
        /// The frame as it went, for the inspector.
        #[serde(skip)]
        pub raw: Vec<u8>,
    }

    #[derive(Debug, Clone, Default, Serialize, ToSchema)]
    pub struct Counts {
        /// Commands from the apps, and of them those the cache answered.
        pub from_apps: u64,
        pub cached: u64,
        /// Commands of the splitter's own, and the panel's.
        pub from_splitter: u64,
        pub from_panel: u64,
        /// Frames from the radio: answers, and pushes it said on its own.
        pub replies: u64,
        pub pushes: u64,
        /// Bytes to the radio (cache answers left out) and from it.
        pub bytes_out: u64,
        pub bytes_in: u64,
    }

    #[derive(Debug, Clone, Default, Serialize, ToSchema)]
    pub struct Hour {
        /// Unix time the hour starts at.
        pub start: i64,
        /// Packets the radio heard (LOG_RX_DATA).
        pub heard: u32,
        /// Packets the radio took to send for the apps and the panel.
        pub sent: u32,
        /// The radio's health over the hour, for the database's figures.
        #[serde(skip)]
        pub battery: Mean,
        #[serde(skip)]
        pub util: Mean,
        #[serde(skip)]
        pub air: Mean,
        #[serde(skip)]
        pub noise: Mean,
    }

    /// A sum and how many went into it.
    #[derive(Debug, Clone, Copy, Default)]
    pub struct Mean {
        pub sum: f64,
        pub n: i64,
    }

    impl Mean {
        fn add(&mut self, v: Option<f64>) {
            if let Some(v) = v.filter(|v| v.is_finite()) {
                self.sum += v;
                self.n += 1;
            }
        }
    }

    impl Hour {
        fn row(&self) -> HourRow {
            HourRow {
                start: self.start,
                heard: i64::from(self.heard),
                sent: i64::from(self.sent),
                battery_sum: self.battery.sum,
                battery_n: self.battery.n,
                util_sum: self.util.sum,
                util_n: self.util.n,
                air_sum: self.air.sum,
                air_n: self.air.n,
                noise_sum: self.noise.sum,
                noise_n: self.noise.n,
            }
        }

        fn from_row(r: &HourRow) -> Self {
            let mean = |sum, n| Mean { sum, n };
            Self {
                start: r.start,
                heard: u32::try_from(r.heard).unwrap_or(u32::MAX),
                sent: u32::try_from(r.sent).unwrap_or(u32::MAX),
                battery: mean(r.battery_sum, r.battery_n),
                util: mean(r.util_sum, r.util_n),
                air: mean(r.air_sum, r.air_n),
                noise: mean(r.noise_sum, r.noise_n),
            }
        }
    }

    /// A command, by its code: how often and what became of it.
    #[derive(Debug, Clone, Default, Serialize, ToSchema)]
    pub struct CommandCount {
        pub name: String,
        pub count: u64,
        pub cached: u64,
        pub errors: u64,
        pub timeouts: u64,
    }

    #[derive(Debug, Clone, Default, Serialize, ToSchema)]
    pub struct NameCount {
        pub name: String,
        pub count: u64,
    }

    /// An app, by port and name, and what became of its commands.
    #[derive(Debug, Clone, Default, Serialize, ToSchema)]
    pub struct AppCount {
        pub port: u16,
        /// `null` for commands before it said its name.
        pub app: Option<String>,
        pub commands: u64,
        pub cached: u64,
        pub errors: u64,
        pub timeouts: u64,
        /// Packets the radio took to send for it.
        pub sent: u64,
    }

    #[derive(Debug, Clone, Default, Serialize, ToSchema)]
    pub struct TypeCount {
        pub payload_type: String,
        pub count: u64,
        pub bytes: u64,
    }

    #[derive(Debug, Clone, Default, Serialize, ToSchema)]
    pub struct Signal {
        /// Packets heard straight from their sender (no hops), the only
        /// ones whose SNR and RSSI say how the sender is heard.
        pub direct: u64,
        pub snr_min: Option<f32>,
        pub snr_avg: Option<f32>,
        pub snr_max: Option<f32>,
        pub rssi_min: Option<i8>,
        pub rssi_avg: Option<f32>,
        pub rssi_max: Option<i8>,
    }

    /// What the radio heard, from its LOG_RX_DATA.
    #[derive(Debug, Clone, Default, Serialize, ToSchema)]
    pub struct HeardStats {
        pub packets: u64,
        pub bytes: u64,
        pub flood: u64,
        pub direct: u64,
        /// Most heard first.
        pub types: Vec<TypeCount>,
        /// Packets by hops they came through: index 0 is straight from
        /// the sender, the last one counts those and more.
        pub hops: Vec<u64>,
        pub signal: Signal,
    }

    /// Counters since the splitter started.
    #[derive(Debug, Clone, Serialize, ToSchema)]
    pub struct Stats {
        /// Unix time counting started at.
        pub since: i64,
        pub counts: Counts,
        /// Packets the radio took to send for the apps and the panel.
        pub sent: u64,
        /// The last 24 hours, oldest first; those before the start as the
        /// database kept them.
        pub hourly: Vec<Hour>,
        /// Most used first.
        pub commands: Vec<CommandCount>,
        /// What the radio said on its own, most said first.
        pub pushes: Vec<NameCount>,
        pub apps: Vec<AppCount>,
        pub heard: HeardStats,
    }

    /// What the radio says of itself, when the splitter asks: its battery
    /// and its stats, core, radio and packets.
    #[derive(Debug, Clone, Default, Serialize, ToSchema)]
    pub struct HealthSample {
        /// Unix time in milliseconds.
        pub at: i64,
        pub millivolts: Option<u16>,
        /// Storage, in KB.
        pub used_kb: Option<u32>,
        pub total_kb: Option<u32>,
        /// Seconds since it booted.
        pub uptime: Option<u32>,
        /// Its error flags.
        pub errors: Option<u16>,
        /// Packets in its send queue.
        pub queue: Option<u8>,
        /// dBm.
        pub noise_floor: Option<i16>,
        pub last_rssi: Option<i8>,
        pub last_snr: Option<f32>,
        /// Seconds it spent sending and receiving since it booted.
        pub tx_air_secs: Option<u32>,
        pub rx_air_secs: Option<u32>,
        /// Percent of the time since the sample before it spent sending,
        /// and receiving; `null` for the first after a boot.
        pub air_tx: Option<f32>,
        pub air_rx: Option<f32>,
        /// Packets since it booted.
        pub recv: Option<u32>,
        pub sent: Option<u32>,
        pub sent_flood: Option<u32>,
        pub sent_direct: Option<u32>,
        pub recv_flood: Option<u32>,
        pub recv_direct: Option<u32>,
        pub recv_errors: Option<u32>,
    }

    #[derive(Debug, Clone, Default, Serialize, ToSchema)]
    pub struct Health {
        /// Oldest first.
        pub samples: Vec<HealthSample>,
    }

    /// Which frames of the log to give.
    #[derive(Debug, Clone, Default)]
    pub struct Filter {
        pub before: Option<u64>,
        pub after: Option<u64>,
        pub limit: usize,
        pub direction: Option<Direction>,
        pub code: Option<u8>,
        /// `app`, `splitter`: who sent it, or who got it.
        pub party: Option<String>,
        /// An app's port: what it sent and what it got.
        pub port: Option<u16>,
        /// Only packets heard, of this payload type if given.
        pub heard: bool,
        pub payload_type: Option<String>,
    }

    #[derive(Default)]
    struct SignalSums {
        direct: u64,
        snr_sum: f64,
        snr_min: Option<f32>,
        snr_max: Option<f32>,
        rssi_sum: f64,
        rssi_min: Option<i8>,
        rssi_max: Option<i8>,
    }

    #[derive(Default)]
    pub struct Traffic {
        started: i64,
        seq: u64,
        log: VecDeque<Frame>,
        counts: Counts,
        sent: u64,
        hourly: VecDeque<Hour>,
        commands: BTreeMap<u8, CommandCount>,
        pushes: BTreeMap<u8, NameCount>,
        apps: BTreeMap<(u16, Option<String>), AppCount>,
        heard: HeardStats,
        types: BTreeMap<String, TypeCount>,
        /// HOPS long.
        hops: Vec<u64>,
        signal: SignalSums,
        health: VecDeque<HealthSample>,
        /// The sample being taken, from the answers to a health poll.
        partial: Option<HealthSample>,
    }

    fn now_ms() -> i64 {
        chrono::Utc::now().timestamp_millis()
    }

    fn push_capped<T>(ring: &mut VecDeque<T>, item: T, max: usize) {
        if ring.len() == max {
            ring.pop_front();
        }
        ring.push_back(item);
    }

    /// A command's name, as the protocol has it.
    pub fn command_name(code: u8) -> String {
        CommandCode::from_byte(code).map_or_else(|| format!("CMD_0x{code:02x}"), |c| c.to_string())
    }

    /// An answer's or a push's name, as the protocol has it.
    pub fn response_name(code: u8) -> String {
        ResponseCode::from_byte(code)
            .map_or_else(|| format!("RESP_0x{code:02x}"), |c| c.to_string())
    }

    fn heard_of(frame: &[u8]) -> Option<HeardPacket> {
        let h = Heard::parse(frame)?;
        Some(HeardPacket {
            snr: h.snr,
            rssi: h.rssi,
            route: h.route.to_owned(),
            payload_type: h.payload_type.to_owned(),
            hops: h.path.len(),
            path: h.path,
            size: h.payload.len(),
        })
    }

    fn summary(direction: Direction, frame: &[u8], heard: Option<&HeardPacket>) -> String {
        if let Some(h) = heard {
            let hops = match h.hops {
                0 => "direct from its sender".to_owned(),
                1 => "1 hop".to_owned(),
                n => format!("{n} hops"),
            };
            return format!(
                "{} · {} · {hops} · {:.1} dB · {} dBm",
                h.payload_type, h.route, h.snr, h.rssi
            );
        }
        let code = frame[0];
        let decoded = match direction {
            Direction::ToRadio => decode_command_payload(code, frame),
            Direction::FromRadio => decode_response_payload(code, frame),
        };
        decoded.map(|d| format_decoded(&d)).unwrap_or_default()
    }

    fn app_key(origin: &Origin) -> Option<(u16, Option<String>)> {
        match origin {
            Origin::App { port, app } => Some((*port, app.clone())),
            Origin::Splitter | Origin::Panel => None,
        }
    }

    impl Traffic {
        pub fn new() -> Self {
            Self {
                started: chrono::Utc::now().timestamp(),
                hops: vec![0; HOPS],
                ..Default::default()
            }
        }

        /// A command an app or the splitter sent. Returns its place in
        /// the log.
        pub fn command(&mut self, origin: impl FnOnce() -> Origin, frame: &[u8]) -> Option<u64> {
            Some(self.command_at(origin(), frame, now_ms()))
        }

        fn command_at(&mut self, origin: Origin, frame: &[u8], at: i64) -> u64 {
            let code = frame[0];
            let name = command_name(code);
            let count = self.commands.entry(code).or_insert_with(|| CommandCount {
                name: name.clone(),
                ..Default::default()
            });
            count.count += 1;
            match &origin {
                Origin::App { .. } => self.counts.from_apps += 1,
                Origin::Splitter => self.counts.from_splitter += 1,
                Origin::Panel => self.counts.from_panel += 1,
            }
            if let Some(key) = app_key(&origin) {
                let app = self.apps.entry(key.clone()).or_insert_with(|| AppCount {
                    port: key.0,
                    app: key.1,
                    ..Default::default()
                });
                app.commands += 1;
            }
            self.push(Frame {
                seq: 0,
                at,
                direction: Direction::ToRadio,
                code,
                name,
                summary: summary(Direction::ToRadio, frame, None),
                size: frame.len(),
                origin: Some(origin),
                delivery: None,
                outcome: None,
                heard: None,
                raw: frame.to_vec(),
            })
        }

        /// A frame from the radio. Returns its place in the log.
        pub fn radio_frame(&mut self, frame: &[u8]) -> Option<u64> {
            Some(self.radio_frame_at(frame, now_ms()))
        }

        fn radio_frame_at(&mut self, frame: &[u8], at: i64) -> u64 {
            let code = frame[0];
            let name = response_name(code);
            self.counts.bytes_in += frame.len() as u64;
            if code >= 0x80 {
                self.counts.pushes += 1;
                self.pushes
                    .entry(code)
                    .or_insert_with(|| NameCount {
                        name: name.clone(),
                        count: 0,
                    })
                    .count += 1;
            } else {
                self.counts.replies += 1;
            }
            let heard = (code == 0x88).then(|| heard_of(frame)).flatten();
            if let Some(h) = &heard {
                self.count_heard(h);
                self.hour(at / 1000).heard += 1;
            }
            self.push(Frame {
                seq: 0,
                at,
                direction: Direction::FromRadio,
                code,
                name,
                summary: summary(Direction::FromRadio, frame, heard.as_ref()),
                size: frame.len(),
                origin: None,
                delivery: None,
                outcome: None,
                heard,
                raw: frame.to_vec(),
            })
        }

        fn push(&mut self, mut frame: Frame) -> u64 {
            self.seq += 1;
            frame.seq = self.seq;
            push_capped(&mut self.log, frame, LOG_MAX);
            self.seq
        }

        fn frame_mut(&mut self, seq: u64) -> Option<&mut Frame> {
            let at = self.log.binary_search_by_key(&seq, |f| f.seq).ok()?;
            self.log.get_mut(at)
        }

        /// Where a frame from the radio went.
        pub fn delivered(&mut self, seq: Option<u64>, delivery: impl FnOnce() -> Delivery) {
            if let Some(frame) = seq.and_then(|seq| self.frame_mut(seq)) {
                frame.delivery = Some(delivery());
            }
        }

        /// A frame from the radio answers this command: it went to whoever
        /// sent it. Whether the command was in the log.
        pub fn reply_to(&mut self, seq: Option<u64>, command: Option<u64>) -> bool {
            let Some(origin) = command
                .and_then(|c| self.frame_mut(c))
                .and_then(|c| c.origin.clone())
            else {
                return false;
            };
            self.delivered(seq, || match origin {
                Origin::App { port, app } => Delivery::App { port, app },
                Origin::Splitter => Delivery::Splitter,
                Origin::Panel => Delivery::Panel,
            });
            true
        }

        /// What became of a command; the first word stands.
        pub fn settle(&mut self, seq: Option<u64>, outcome: Outcome) {
            self.settle_at(seq, outcome, now_ms());
        }

        fn settle_at(&mut self, seq: Option<u64>, outcome: Outcome, at: i64) {
            let Some(frame) = seq.and_then(|seq| self.frame_mut(seq)) else {
                return;
            };
            if frame.outcome.is_some() {
                return;
            }
            frame.outcome = Some(outcome);
            let (code, size, origin) = (frame.code, frame.size, frame.origin.clone());
            if !matches!(outcome, Outcome::Cached | Outcome::Dropped) {
                self.counts.bytes_out += size as u64;
            }
            let command = self.commands.entry(code).or_default();
            let app = origin
                .as_ref()
                .and_then(app_key)
                .and_then(|key| self.apps.get_mut(&key));
            let mut app = app;
            match outcome {
                Outcome::Cached => {
                    command.cached += 1;
                    self.counts.cached += 1;
                    if let Some(app) = app.as_mut() {
                        app.cached += 1;
                    }
                }
                Outcome::Error { .. } => {
                    command.errors += 1;
                    if let Some(app) = app.as_mut() {
                        app.errors += 1;
                    }
                }
                Outcome::Timeout => {
                    command.timeouts += 1;
                    if let Some(app) = app.as_mut() {
                        app.timeouts += 1;
                    }
                }
                Outcome::Sent => {
                    self.sent += 1;
                    if let Some(app) = app.as_mut() {
                        app.sent += 1;
                    }
                    self.hour(at / 1000).sent += 1;
                }
                Outcome::Ok | Outcome::Dropped => {}
            }
        }

        fn count_heard(&mut self, h: &HeardPacket) {
            let heard = &mut self.heard;
            heard.packets += 1;
            heard.bytes += h.size as u64;
            if h.route.ends_with("flood") {
                heard.flood += 1;
            } else {
                heard.direct += 1;
            }
            let kind = self
                .types
                .entry(h.payload_type.clone())
                .or_insert_with(|| TypeCount {
                    payload_type: h.payload_type.clone(),
                    ..Default::default()
                });
            kind.count += 1;
            kind.bytes += h.size as u64;
            self.hops[h.hops.min(HOPS - 1)] += 1;
            if h.hops == 0 {
                let s = &mut self.signal;
                s.direct += 1;
                s.snr_sum += f64::from(h.snr);
                s.snr_min = Some(s.snr_min.map_or(h.snr, |m| m.min(h.snr)));
                s.snr_max = Some(s.snr_max.map_or(h.snr, |m| m.max(h.snr)));
                s.rssi_sum += f64::from(h.rssi);
                s.rssi_min = Some(s.rssi_min.map_or(h.rssi, |m| m.min(h.rssi)));
                s.rssi_max = Some(s.rssi_max.map_or(h.rssi, |m| m.max(h.rssi)));
            }
        }

        // --- Health ---

        /// A health poll begins: the answers to it make a sample.
        pub fn begin_sample(&mut self) {
            self.partial = Some(HealthSample {
                at: now_ms(),
                ..Default::default()
            });
        }

        /// The radio's battery, as it answered anybody: it goes into the
        /// sample being taken, if any.
        pub fn battery(&mut self, b: Battery) {
            if let Some(s) = self.partial.as_mut() {
                s.millivolts = Some(b.millivolts);
                s.used_kb = b.used_kb;
                s.total_kb = b.total_kb;
            }
        }

        /// The radio's stats, as it answered anybody: they go into the
        /// sample being taken, if any.
        pub fn radio_stats(&mut self, stats: RadioStats) {
            let Some(s) = self.partial.as_mut() else {
                return;
            };
            match stats {
                RadioStats::Core {
                    millivolts,
                    uptime,
                    errors,
                    queue,
                } => {
                    s.millivolts = s.millivolts.or(Some(millivolts));
                    s.uptime = Some(uptime);
                    s.errors = Some(errors);
                    s.queue = Some(queue);
                }
                RadioStats::Radio {
                    noise_floor,
                    last_rssi,
                    last_snr,
                    tx_air_secs,
                    rx_air_secs,
                } => {
                    s.noise_floor = Some(noise_floor);
                    s.last_rssi = Some(last_rssi);
                    s.last_snr = Some(last_snr);
                    s.tx_air_secs = Some(tx_air_secs);
                    s.rx_air_secs = Some(rx_air_secs);
                }
                RadioStats::Packets {
                    recv,
                    sent,
                    sent_flood,
                    sent_direct,
                    recv_flood,
                    recv_direct,
                    recv_errors,
                } => {
                    s.recv = Some(recv);
                    s.sent = Some(sent);
                    s.sent_flood = Some(sent_flood);
                    s.sent_direct = Some(sent_direct);
                    s.recv_flood = Some(recv_flood);
                    s.recv_direct = Some(recv_direct);
                    s.recv_errors = recv_errors;
                }
            }
        }

        /// The health poll is answered: keep its sample, with the share of
        /// airtime since the one before, and count it in its hour.
        pub fn end_sample(&mut self) {
            let Some(mut s) = self.partial.take() else {
                return;
            };
            if s.millivolts.is_none() && s.uptime.is_none() && s.noise_floor.is_none() {
                return;
            }
            if let Some(prev) = self.health.back()
                && let (Some(up), Some(prev_up)) = (s.uptime, prev.uptime)
                && up > prev_up
            {
                let span = f64::from(up - prev_up);
                let share = |now: Option<u32>, before: Option<u32>| match (now, before) {
                    (Some(n), Some(b)) if n >= b => {
                        Some((f64::from(n - b) / span * 100.0).min(100.0) as f32)
                    }
                    _ => None,
                };
                s.air_tx = share(s.tx_air_secs, prev.tx_air_secs);
                s.air_rx = share(s.rx_air_secs, prev.rx_air_secs);
            }
            let hour = self.hour(s.at / 1000);
            hour.battery
                .add(s.millivolts.map(|mv| f64::from(mv) / 1000.0));
            hour.util.add(s.air_rx.map(f64::from));
            hour.air.add(s.air_tx.map(f64::from));
            hour.noise.add(s.noise_floor.map(f64::from));
            push_capped(&mut self.health, s, HEALTH_MAX);
        }

        pub fn health(&self) -> Health {
            Health {
                samples: self.health.iter().cloned().collect(),
            }
        }

        // --- Hours ---

        /// The hour `now` (unix time) falls in, begun if it was not.
        fn hour(&mut self, now: i64) -> &mut Hour {
            let start = now - now.rem_euclid(3600);
            if self.hourly.back().is_none_or(|h| h.start < start) {
                push_capped(
                    &mut self.hourly,
                    Hour {
                        start,
                        ..Default::default()
                    },
                    HOURS as usize,
                );
            }
            // A clock gone back counts in the last hour there is.
            self.hourly.back_mut().expect("an hour was just begun")
        }

        /// The hours the database kept, to go on from them after a
        /// restart: the last day's, oldest first.
        pub fn seed(&mut self, rows: &[HourRow]) {
            self.seed_at(rows, chrono::Utc::now().timestamp());
        }

        fn seed_at(&mut self, rows: &[HourRow], now: i64) {
            let this_hour = now - now.rem_euclid(3600);
            let from = this_hour - (HOURS - 1) * 3600;
            let mut hours: Vec<Hour> = rows
                .iter()
                .filter(|r| r.start >= from && r.start <= this_hour && r.start % 3600 == 0)
                .map(Hour::from_row)
                .collect();
            hours.sort_by_key(|h| h.start);
            self.hourly = hours.into();
        }

        /// This hour and the one before, as they are now, for the database;
        /// this hour is begun if it was not, to say the splitter ran in it.
        pub fn hours_now(&mut self) -> Vec<HourRow> {
            self.hours_now_at(chrono::Utc::now().timestamp())
        }

        fn hours_now_at(&mut self, now: i64) -> Vec<HourRow> {
            let start = self.hour(now).start;
            self.hourly
                .iter()
                .filter(|h| h.start >= start - 3600)
                .map(Hour::row)
                .collect()
        }

        // --- Reading ---

        /// Frames of the log, newest first.
        pub fn frames(&self, filter: &Filter) -> Vec<Frame> {
            let party = |f: &Frame, wanted: &str| match (&f.origin, &f.delivery) {
                (Some(Origin::App { .. }), _) | (_, Some(Delivery::App { .. })) => wanted == "app",
                (Some(Origin::Splitter), _) | (_, Some(Delivery::Splitter)) => wanted == "splitter",
                (Some(Origin::Panel), _) | (_, Some(Delivery::Panel)) => wanted == "panel",
                (_, Some(Delivery::Everybody)) => wanted == "app",
                _ => false,
            };
            let port = |f: &Frame, wanted: u16| match (&f.origin, &f.delivery) {
                (Some(Origin::App { port, .. }), _) | (_, Some(Delivery::App { port, .. })) => {
                    *port == wanted
                }
                _ => false,
            };
            self.log
                .iter()
                .rev()
                .filter(|f| filter.before.is_none_or(|b| f.seq < b))
                .filter(|f| filter.after.is_none_or(|a| f.seq > a))
                .filter(|f| filter.direction.is_none_or(|d| f.direction == d))
                .filter(|f| filter.code.is_none_or(|c| f.code == c))
                .filter(|f| filter.party.as_deref().is_none_or(|p| party(f, p)))
                .filter(|f| filter.port.is_none_or(|p| port(f, p)))
                .filter(|f| !filter.heard || f.heard.is_some())
                .filter(|f| {
                    filter.payload_type.as_deref().is_none_or(|t| {
                        f.heard
                            .as_ref()
                            .is_some_and(|h| h.payload_type.eq_ignore_ascii_case(t))
                    })
                })
                .take(filter.limit)
                .cloned()
                .collect()
        }

        /// One frame of the log, by its place in it.
        pub fn frame(&self, seq: u64) -> Option<Frame> {
            let at = self.log.binary_search_by_key(&seq, |f| f.seq).ok()?;
            self.log.get(at).cloned()
        }

        pub fn stats(&self) -> Stats {
            self.stats_at(chrono::Utc::now().timestamp())
        }

        fn stats_at(&self, now: i64) -> Stats {
            let this_hour = now - now.rem_euclid(3600);
            let hourly = (0..HOURS)
                .rev()
                .map(|ago| {
                    let start = this_hour - ago * 3600;
                    self.hourly
                        .iter()
                        .find(|h| h.start == start)
                        .cloned()
                        .unwrap_or(Hour {
                            start,
                            ..Default::default()
                        })
                })
                .collect();
            let mut commands: Vec<CommandCount> = self.commands.values().cloned().collect();
            commands.sort_by_key(|c| std::cmp::Reverse(c.count));
            let mut pushes: Vec<NameCount> = self.pushes.values().cloned().collect();
            pushes.sort_by_key(|p| std::cmp::Reverse(p.count));
            let mut types: Vec<TypeCount> = self.types.values().cloned().collect();
            types.sort_by_key(|t| std::cmp::Reverse(t.count));
            let s = &self.signal;
            let n = s.direct.max(1) as f64;
            Stats {
                since: self.started,
                counts: self.counts.clone(),
                sent: self.sent,
                hourly,
                commands,
                pushes,
                apps: self.apps.values().cloned().collect(),
                heard: HeardStats {
                    types,
                    hops: self.hops.to_vec(),
                    signal: Signal {
                        direct: s.direct,
                        snr_min: s.snr_min,
                        snr_avg: s.snr_min.map(|_| (s.snr_sum / n) as f32),
                        snr_max: s.snr_max,
                        rssi_min: s.rssi_min,
                        rssi_avg: s.rssi_min.map(|_| (s.rssi_sum / n) as f32),
                        rssi_max: s.rssi_max,
                    },
                    ..self.heard.clone()
                },
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        fn app(port: u16) -> Origin {
            Origin::App {
                port,
                app: Some("phone".into()),
            }
        }

        /// A LOG_RX_DATA of an advert flooded through two repeaters.
        fn heard_advert(snr_quarters: i8, rssi: i8, hops: u8) -> Vec<u8> {
            let mut f = vec![0x88, snr_quarters.cast_unsigned(), rssi.cast_unsigned()];
            f.push((0x04 << 2) | 0x01); // ADVERT, flood
            f.push(hops);
            f.extend((0..hops).map(|h| 0x10 + h));
            f.extend([0xaa; 100]);
            f
        }

        #[test]
        fn commands_are_logged_with_who_sent_them_and_what_became_of_them() {
            let mut t = Traffic::new();
            let send = t.command_at(
                app(5000),
                &[0x02, 0, 0, 1, 2, 3, 4, 9, 9, 9, 9, 9, 9, b'h'],
                0,
            );
            let cached = t.command_at(app(5000), &[0x16, 3], 0);
            let poll = t.command_at(Origin::Splitter, &[0x14], 0);
            t.settle_at(Some(send), Outcome::Sent, 0);
            t.settle_at(Some(send), Outcome::Timeout, 0);
            t.settle_at(Some(cached), Outcome::Cached, 0);
            t.settle_at(Some(poll), Outcome::Error { code: 1 }, 0);

            let stats = t.stats_at(0);
            assert_eq!(stats.counts.from_apps, 2);
            assert_eq!(stats.counts.from_splitter, 1);
            assert_eq!(stats.counts.cached, 1);
            assert_eq!(stats.sent, 1);
            assert_eq!(stats.hourly.last().unwrap().sent, 1);
            let phone = &stats.apps[0];
            assert_eq!(
                (phone.commands, phone.cached, phone.sent, phone.timeouts),
                (2, 1, 1, 0)
            );
            let battery = stats
                .commands
                .iter()
                .find(|c| c.name == command_name(0x14))
                .unwrap();
            assert_eq!(battery.errors, 1);

            let frames = t.frames(&Filter {
                limit: 10,
                party: Some("splitter".into()),
                ..Default::default()
            });
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0].outcome, Some(Outcome::Error { code: 1 }));
        }

        #[test]
        fn packets_heard_count_by_type_hops_and_signal() {
            let mut t = Traffic::new();
            let seq = t.radio_frame_at(&heard_advert(-34, -90, 2), 0);
            t.radio_frame_at(&heard_advert(20, -60, 0), 0);
            // Far past Meshtastic's 7, as the MeshCore mesh often is.
            t.radio_frame_at(&heard_advert(20, -100, 20), 0);
            t.delivered(Some(seq), || Delivery::Everybody);

            let frame = t.frame(seq).unwrap();
            let heard = frame.heard.as_ref().unwrap();
            assert_eq!(
                (heard.payload_type.as_str(), heard.route.as_str()),
                ("ADVERT", "flood")
            );
            assert_eq!(heard.path, ["10", "11"]);
            assert_eq!(frame.summary, "ADVERT · flood · 2 hops · -8.5 dB · -90 dBm");
            assert_eq!(frame.delivery, Some(Delivery::Everybody));

            let stats = t.stats_at(0);
            assert_eq!(stats.counts.pushes, 3);
            assert_eq!(stats.heard.packets, 3);
            assert_eq!(stats.heard.types[0].count, 3);
            assert_eq!(stats.heard.hops.len(), 65);
            assert_eq!(stats.heard.hops[0..3], [1, 0, 1]);
            assert_eq!(stats.heard.hops[20], 1);
            // Only the one heard from its sender says how it is heard.
            assert_eq!(stats.heard.signal.direct, 1);
            assert_eq!(stats.heard.signal.rssi_max, Some(-60));
            assert_eq!(stats.hourly.last().unwrap().heard, 3);
            let heard_only = t.frames(&Filter {
                limit: 10,
                heard: true,
                payload_type: Some("advert".into()),
                ..Default::default()
            });
            assert_eq!(heard_only.len(), 3);
        }

        #[test]
        fn a_health_sample_takes_the_airtime_since_the_one_before() {
            let mut t = Traffic::new();
            let radio = |tx, rx| RadioStats::Radio {
                noise_floor: -112,
                last_rssi: -80,
                last_snr: 5.0,
                tx_air_secs: tx,
                rx_air_secs: rx,
            };
            let core = |uptime| RadioStats::Core {
                millivolts: 4100,
                uptime,
                errors: 0,
                queue: 0,
            };
            t.radio_stats(core(100)); // nobody asked: no sample
            t.end_sample();
            assert!(t.health().samples.is_empty());

            t.begin_sample();
            t.radio_stats(core(1000));
            t.radio_stats(radio(10, 100));
            t.end_sample();
            t.begin_sample();
            t.battery(Battery {
                millivolts: 3900,
                used_kb: None,
                total_kb: None,
            });
            t.radio_stats(core(1100));
            t.radio_stats(radio(15, 130));
            t.end_sample();

            let samples = t.health().samples;
            assert_eq!(samples.len(), 2);
            assert_eq!(samples[0].air_tx, None);
            assert_eq!(samples[1].air_tx, Some(5.0));
            assert_eq!(samples[1].air_rx, Some(30.0));
            assert_eq!(samples[1].millivolts, Some(3900));
            let hour = t.hours_now().pop().unwrap();
            assert_eq!(hour.battery_n, 2);
            assert_eq!(hour.air_n, 1);
            assert_eq!(hour.noise_sum, -224.0);
        }

        #[test]
        fn the_hours_go_on_from_those_kept() {
            let mut t = Traffic::new();
            let now = 10 * 3600 + 5;
            let kept = |start, heard| HourRow {
                start,
                heard,
                ..Default::default()
            };
            t.seed_at(&[kept(9 * 3600, 4), kept(3600 * -20, 9)], now);
            t.radio_frame_at(&heard_advert(0, -80, 1), now * 1000);
            let rows = t.hours_now_at(now);
            assert_eq!(
                rows.iter().map(|r| (r.start, r.heard)).collect::<Vec<_>>(),
                [(9 * 3600, 4), (10 * 3600, 1)]
            );
        }
    }
}
