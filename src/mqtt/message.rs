//! What an observer publishes, as the MeshCore observers do (the MQTT
//! firmware of agessaman's fork, meshcore-packet-capture, meshcoretomqtt)
//! and as Meshview Core and CoreScope read it: a packet heard, with the
//! bytes it had on the air, and the observer's status.

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::core::{KeptStats, RadioView};
use crate::protocol::info::Stats;

/// TRACE, whose hash takes its path length too.
const TRACE: u8 = 0x09;

/// Who the observer is, and what is said of it, from what the radio says
/// of itself.
#[derive(Debug, Clone, PartialEq)]
pub struct Observer {
    /// Its public key, in upper-case hex: its topic.
    pub key: String,
    pub name: String,
    /// `freq,bw,sf,cr`, as the firmware writes it.
    pub radio: String,
    pub spreading_factor: u8,
    pub model: Option<String>,
    pub firmware: Option<String>,
    pub repeat: Option<bool>,
    pub position: Option<(f64, f64)>,
}

impl Observer {
    /// The observer, once the radio has said who it is.
    pub fn of(view: &RadioView) -> Option<Self> {
        let me = view.self_info.as_ref()?;
        let device = view.device_info.as_ref();
        Some(Self {
            key: me.public_key.to_uppercase(),
            name: me.name.clone(),
            radio: format!(
                "{:.6},{:.1},{},{}",
                me.frequency, me.bandwidth, me.spreading_factor, me.coding_rate
            ),
            spreading_factor: me.spreading_factor,
            model: device.and_then(|d| d.model.clone()),
            firmware: device.and_then(|d| d.firmware.clone()),
            repeat: device.and_then(|d| d.repeat),
            position: me.lat.zip(me.lon),
        })
    }
}

/// The time as the observers write it: UTC, to the microsecond.
fn timestamp(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Micros, false)
}

/// The firmware's score for a packet heard (`packetScoreInt`,
/// src/helpers/radiolib/RadioLibWrappers.cpp): how far its SNR is over
/// what its spreading factor needs, less for a longer packet.
pub fn score(snr: f32, spreading_factor: u8, len: usize) -> f32 {
    const NEEDED: [f32; 6] = [-7.5, -10.0, -12.5, -15.0, -17.5, -20.0];
    let Some(&needed) = spreading_factor
        .checked_sub(7)
        .and_then(|i| NEEDED.get(usize::from(i)))
    else {
        return 0.0;
    };
    if snr < needed {
        return 0.0;
    }
    #[allow(clippy::cast_precision_loss)]
    let penalty = 1.0 - len as f32 / 256.0;
    ((snr - needed) / 10.0 * penalty).clamp(0.0, 1.0)
}

/// What the packet's own bytes say (`Packet::readFrom`, src/Packet.cpp).
struct OnAir {
    route_type: u8,
    payload_type: u8,
    payload_len: usize,
    hash: [u8; 8],
}

impl OnAir {
    fn read(raw: &[u8]) -> Option<Self> {
        let header = *raw.first()?;
        let route_type = header & 0x03;
        let payload_type = (header >> 2) & 0x0F;
        let mut i = 1;
        if matches!(route_type, 0x00 | 0x03) {
            i += 4;
        }
        let path_len = *raw.get(i)?;
        i += 1;
        let size = usize::from(path_len >> 6) + 1;
        let path_bytes = usize::from(path_len & 63) * size;
        if size > 3 || path_bytes > 64 {
            return None;
        }
        let payload = raw.get(i + path_bytes..).filter(|p| !p.is_empty())?;
        // `Packet::calculatePacketHash`: a 16-bit path length on a trace.
        let mut sha = Sha256::new();
        sha.update([payload_type]);
        if payload_type == TRACE {
            sha.update(u16::from(path_len).to_le_bytes());
        }
        sha.update(payload);
        let mut hash = [0; 8];
        hash.copy_from_slice(&sha.finalize()[..8]);
        Some(Self {
            route_type,
            payload_type,
            payload_len: payload.len(),
            hash,
        })
    }
}

/// A packet heard, from the radio's LOG_RX_DATA (0x88: SNR in quarters of
/// a dB, RSSI, then the packet as it was on the air). The numbers go as
/// text, as every observer writes them. A packet whose bytes do not read
/// goes with them all the same, for whoever reads them to judge.
pub fn packet(frame: &[u8], observer: &Observer, at: DateTime<Utc>) -> Option<Value> {
    if frame.first() != Some(&0x88) || frame.len() < 4 {
        return None;
    }
    let snr = f32::from(frame[1].cast_signed()) / 4.0;
    let rssi = frame[2].cast_signed();
    let raw = &frame[3..];
    let mut m = Map::new();
    m.insert("origin".into(), observer.name.clone().into());
    m.insert("origin_id".into(), observer.key.clone().into());
    m.insert("timestamp".into(), timestamp(at).into());
    m.insert("type".into(), "PACKET".into());
    m.insert("direction".into(), "rx".into());
    m.insert("time".into(), at.format("%H:%M:%S").to_string().into());
    m.insert("date".into(), at.format("%d/%m/%Y").to_string().into());
    m.insert("len".into(), raw.len().to_string().into());
    if let Some(p) = OnAir::read(raw) {
        m.insert("packet_type".into(), p.payload_type.to_string().into());
        // As the firmware's observers say it: direct or not.
        let route = if p.route_type >= 2 { "D" } else { "F" };
        m.insert("route".into(), route.into());
        m.insert("payload_len".into(), p.payload_len.to_string().into());
        m.insert("hash".into(), hex::encode_upper(p.hash).into());
    }
    m.insert("raw".into(), hex::encode_upper(raw).into());
    m.insert("SNR".into(), format!("{snr:.1}").into());
    m.insert("RSSI".into(), rssi.to_string().into());
    let score = score(snr, observer.spreading_factor, raw.len());
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    m.insert("score".into(), ((score * 1000.0) as u32).to_string().into());
    Some(Value::Object(m))
}

/// The observer's stats, as the firmware's observers name them, each left
/// out until the radio has told it.
fn stats(kept: &KeptStats, battery_mv: Option<u16>) -> Map<String, Value> {
    let mut m = Map::new();
    let mut put = |key: &str, value: Value| {
        m.insert(key.into(), value);
    };
    match kept.core {
        Some(Stats::Core {
            millivolts,
            uptime,
            errors,
            queue,
        }) => {
            put("battery_mv", millivolts.into());
            put("uptime_secs", uptime.into());
            put("errors", errors.into());
            put("queue_len", queue.into());
        }
        _ => {
            if let Some(mv) = battery_mv {
                put("battery_mv", mv.into());
            }
        }
    }
    if let Some(Stats::Radio {
        noise_floor,
        tx_air_secs,
        rx_air_secs,
        ..
    }) = kept.radio
    {
        put("noise_floor", noise_floor.into());
        put("tx_air_secs", tx_air_secs.into());
        put("rx_air_secs", rx_air_secs.into());
    }
    if let Some(Stats::Packets {
        recv,
        sent,
        recv_errors,
        ..
    }) = kept.packets
    {
        put("packets_received", recv.into());
        put("packets_sent", sent.into());
        if let Some(errors) = recv_errors {
            put("recv_errors", errors.into());
        }
    }
    m
}

/// The observer's status: `online` with what it is and its stats, or
/// `offline`, which goes as the will too.
pub fn status(
    online: bool,
    observer: &Observer,
    view: Option<&RadioView>,
    client: &str,
    position: bool,
    at: DateTime<Utc>,
) -> Value {
    let mut m = Map::new();
    m.insert(
        "status".into(),
        if online { "online" } else { "offline" }.into(),
    );
    m.insert("timestamp".into(), timestamp(at).into());
    m.insert("origin".into(), observer.name.clone().into());
    m.insert("origin_id".into(), observer.key.clone().into());
    if let Some(model) = &observer.model {
        m.insert("model".into(), model.clone().into());
    }
    if let Some(firmware) = &observer.firmware {
        m.insert("firmware_version".into(), firmware.clone().into());
    }
    m.insert("radio".into(), observer.radio.clone().into());
    m.insert("client_version".into(), client.into());
    if let Some(repeat) = observer.repeat {
        m.insert("repeat".into(), if repeat { "on" } else { "off" }.into());
    }
    if position && let Some((lat, lon)) = observer.position {
        m.insert("lat".into(), json!(lat));
        m.insert("lon".into(), json!(lon));
    }
    if online && let Some(view) = view {
        let stats = stats(&view.stats, view.battery.map(|(_, b)| b.millivolts));
        if !stats.is_empty() {
            m.insert("stats".into(), Value::Object(stats));
        }
    }
    Value::Object(m)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn observer() -> Observer {
        Observer {
            key: "5851088257110EB7BA81912AD1752030FBA8A6AC5FFDA63893BD96398E91E1BD".into(),
            name: "Observer".into(),
            radio: "869.618000,62.5,8,8".into(),
            spreading_factor: 8,
            model: Some("Heltec V3".into()),
            firmware: Some("v1.15.0".into()),
            repeat: Some(false),
            position: Some((42.4, -8.8)),
        }
    }

    fn at() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 1, 9, 53, 54).unwrap()
    }

    /// A packet a real observer published (meshview/core's captures),
    /// heard at 11.25 dB and -97 dBm: the same hash, route and lengths.
    #[test]
    fn a_packet_reads_as_the_observers_wrote_it() {
        let raw = hex::decode(
            "1546353536367301CA983F60C14F282F8A0E8F91F26955CB0A8FC9585D92E12CE86F51404F22FFA4\
             F4A16F89FABC6198D77F22F93B3838B62C98B4CB97DDFEAEB4C73BF999E05BF62DC8C19553918194F7\
             FAE6BFF698A94AC327677F3F50735623",
        )
        .unwrap();
        let mut frame = vec![0x88, 45, (-97i8).cast_unsigned()];
        frame.extend(&raw);
        let p = packet(&frame, &observer(), at()).unwrap();
        assert_eq!(p["hash"], "4B68D03742C93117");
        assert_eq!(p["route"], "F");
        assert_eq!(p["packet_type"], "5");
        assert_eq!(p["len"], "97");
        assert_eq!(p["payload_len"], "83");
        assert_eq!(p["SNR"], "11.2");
        assert_eq!(p["RSSI"], "-97");
        assert_eq!(p["direction"], "rx");
        assert_eq!(p["timestamp"], "2026-12-01T09:53:54.000000+00:00");
        assert_eq!(p["time"], "09:53:54");
        assert_eq!(p["date"], "01/12/2026");
        assert_eq!(p["raw"], hex::encode_upper(&raw));
        assert_eq!(p["origin_id"], observer().key);
    }

    /// A direct packet from the same captures: route D, and its hash.
    #[test]
    fn a_direct_packet_says_d() {
        let raw = hex::decode("0241C14F3CADC63938AA2BF74CD3976B6DE3BC9D56742A2A").unwrap();
        let mut frame = vec![0x88, 51, (-43i8).cast_unsigned()];
        frame.extend(&raw);
        let p = packet(&frame, &observer(), at()).unwrap();
        assert_eq!(p["route"], "D");
        assert_eq!(p["hash"], "6472C3F85F57528B");
        assert_eq!(p["payload_len"], "20");
    }

    #[test]
    fn bytes_that_do_not_read_still_go_raw() {
        let p = packet(&[0x88, 0, 0, 0x01], &observer(), at()).unwrap();
        assert_eq!(p["raw"], "01");
        assert!(p.get("hash").is_none());
        assert!(packet(&[0x87, 0, 0, 1], &observer(), at()).is_none());
    }

    #[test]
    fn the_score_is_the_firmware_s() {
        // The captured packet above: SF8, 11.25 dB, 97 bytes.
        assert_eq!((score(11.25, 8, 97) * 1000.0) as u32, 1000);
        // Another, from an observer on SF7 that said 211: -4 dB, 101 bytes.
        assert_eq!((score(-4.0, 7, 101) * 1000.0) as u32, 211);
        assert_eq!(score(-21.0, 12, 10), 0.0);
        assert_eq!(score(10.0, 6, 10), 0.0);
    }

    #[test]
    fn the_status_says_what_it_knows() {
        let s = status(false, &observer(), None, "coresplitter/3", false, at());
        assert_eq!(s["status"], "offline");
        assert_eq!(s["model"], "Heltec V3");
        assert_eq!(s["repeat"], "off");
        assert_eq!(s["client_version"], "coresplitter/3");
        assert!(s.get("lat").is_none());
        assert!(s.get("stats").is_none());
        let s = status(false, &observer(), None, "c", true, at());
        assert_eq!(s["lat"], 42.4);
    }

    #[test]
    fn stats_go_as_numbers_as_they_were_read() {
        let kept = KeptStats {
            core: Some(Stats::Core {
                millivolts: 4100,
                uptime: 3600,
                errors: 0,
                queue: 1,
            }),
            radio: Some(Stats::Radio {
                noise_floor: -110,
                last_rssi: -90,
                last_snr: 5.0,
                tx_air_secs: 12,
                rx_air_secs: 340,
            }),
            packets: None,
        };
        let m = stats(&kept, None);
        assert_eq!(m["battery_mv"], 4100);
        assert_eq!(m["noise_floor"], -110);
        assert_eq!(m["rx_air_secs"], 340);
        assert!(m.get("packets_sent").is_none());
        assert_eq!(stats(&KeptStats::default(), Some(3900))["battery_mv"], 3900);
    }
}
