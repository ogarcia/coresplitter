//! The radio's frames read field by field, as the firmware writes them
//! (examples/companion_radio/MyMesh.cpp and src/Packet.cpp), for the
//! panel: what it is, how it is set, what it holds and what it heard.
//! A frame shorter than a newer firmware's leaves the newer fields out.
#![cfg_attr(not(feature = "panel"), allow(dead_code))]

#[cfg(feature = "panel")]
use serde::Serialize;
#[cfg(feature = "panel")]
use utoipa::ToSchema;

fn u16_at(b: &[u8], at: usize) -> Option<u16> {
    Some(u16::from_le_bytes(b.get(at..at + 2)?.try_into().ok()?))
}

fn i16_at(b: &[u8], at: usize) -> Option<i16> {
    Some(i16::from_le_bytes(b.get(at..at + 2)?.try_into().ok()?))
}

fn u32_at(b: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_le_bytes(b.get(at..at + 4)?.try_into().ok()?))
}

fn i32_at(b: &[u8], at: usize) -> Option<i32> {
    Some(i32::from_le_bytes(b.get(at..at + 4)?.try_into().ok()?))
}

/// A text field padded with zeros, up to the first.
fn text(b: &[u8]) -> String {
    let end = b.iter().position(|&c| c == 0).unwrap_or(b.len());
    String::from_utf8_lossy(&b[..end]).into_owned()
}

/// Degrees from the millionths the firmware keeps; none for 0, 0, which
/// is how it says it has no position.
fn position(lat: i32, lon: i32) -> Option<(f64, f64)> {
    (lat != 0 || lon != 0).then(|| (f64::from(lat) / 1e6, f64::from(lon) / 1e6))
}

/// What a node says it is in its adverts.
pub fn node_type(t: u8) -> &'static str {
    match t {
        1 => "chat",
        2 => "repeater",
        3 => "room",
        4 => "sensor",
        _ => "unknown",
    }
}

/// The radio itself, as it answers APP_START (SELF_INFO, 0x05).
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "panel", derive(Serialize, ToSchema))]
pub struct SelfInfo {
    pub name: String,
    /// Its public key, in hex: who it is on the mesh.
    pub public_key: String,
    /// What it advertises itself as: `chat`...
    pub node_type: String,
    /// dBm it transmits at, and the most it can.
    pub tx_power: u8,
    pub max_tx_power: u8,
    /// Degrees, when it has a position.
    pub lat: Option<f64>,
    pub lon: Option<f64>,
    /// Extra ACKs it sends for each message.
    pub multi_acks: u8,
    /// 0: its adverts carry no position; 1: they do.
    pub advert_loc_policy: u8,
    /// Who it tells its telemetry, each part: 0 nobody, 1 favourites
    /// (those flagged so), 2 everybody.
    pub telemetry_base: u8,
    pub telemetry_location: u8,
    pub telemetry_environment: u8,
    /// Contacts heard are only added by hand.
    pub manual_add_contacts: bool,
    /// MHz and kHz.
    pub frequency: f64,
    pub bandwidth: f64,
    pub spreading_factor: u8,
    pub coding_rate: u8,
}

impl SelfInfo {
    pub fn parse(f: &[u8]) -> Option<Self> {
        if f.first() != Some(&0x05) || f.len() < 58 {
            return None;
        }
        let telemetry = f[46];
        Some(Self {
            node_type: node_type(f[1]).to_owned(),
            tx_power: f[2],
            max_tx_power: f[3],
            public_key: hex::encode(&f[4..36]),
            lat: position(i32_at(f, 36)?, i32_at(f, 40)?).map(|p| p.0),
            lon: position(i32_at(f, 36)?, i32_at(f, 40)?).map(|p| p.1),
            multi_acks: f[44],
            advert_loc_policy: f[45],
            telemetry_base: telemetry & 0x03,
            telemetry_location: (telemetry >> 2) & 0x03,
            telemetry_environment: (telemetry >> 4) & 0x0f,
            manual_add_contacts: f[47] != 0,
            frequency: f64::from(u32_at(f, 48)?) / 1000.0,
            bandwidth: f64::from(u32_at(f, 52)?) / 1000.0,
            spreading_factor: f[56],
            coding_rate: f[57],
            name: String::from_utf8_lossy(&f[58..]).into_owned(),
        })
    }
}

/// What the radio is, as it answers DEVICE_QUERY (DEVICE_INFO, 0x0D).
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "panel", derive(Serialize, ToSchema))]
pub struct DeviceInfo {
    /// The protocol version its firmware speaks.
    pub firmware_code: u8,
    /// Its firmware's version and build date, as it says them.
    pub firmware: Option<String>,
    pub build_date: Option<String>,
    /// The board, as its maker names it.
    pub model: Option<String>,
    pub max_contacts: Option<u32>,
    pub max_channels: Option<u8>,
    /// Whether the BLE PIN is set; never which it is.
    pub ble_pin_set: Option<bool>,
    /// It repeats what it hears (v9 on).
    pub repeat: Option<bool>,
    /// Bytes of each hop in the paths it builds, less one (v10 on).
    pub path_hash_mode: Option<u8>,
}

impl DeviceInfo {
    pub fn parse(f: &[u8]) -> Option<Self> {
        if f.first() != Some(&0x0D) || f.len() < 2 {
            return None;
        }
        let some_text =
            |from: usize, len: usize| f.get(from..from + len).map(text).filter(|t| !t.is_empty());
        Some(Self {
            firmware_code: f[1],
            max_contacts: f.get(2).map(|&n| u32::from(n) * 2),
            max_channels: f.get(3).copied(),
            ble_pin_set: u32_at(f, 4).map(|pin| pin != 0),
            build_date: some_text(8, 12),
            model: some_text(20, 40),
            firmware: some_text(60, 20),
            repeat: f.get(80).map(|&r| r != 0),
            path_hash_mode: f.get(81).copied(),
        })
    }
}

/// The battery and the storage (BATT_AND_STORAGE, 0x0C).
#[derive(Debug, Clone, Copy, PartialEq)]
#[cfg_attr(feature = "panel", derive(Serialize, ToSchema))]
pub struct Battery {
    pub millivolts: u16,
    /// kB of its storage used, and in all.
    pub used_kb: Option<u32>,
    pub total_kb: Option<u32>,
}

impl Battery {
    pub fn parse(f: &[u8]) -> Option<Self> {
        if f.first() != Some(&0x0C) {
            return None;
        }
        Some(Self {
            millivolts: u16_at(f, 1)?,
            used_kb: u32_at(f, 3),
            total_kb: u32_at(f, 7),
        })
    }
}

/// What GET_STATS tells (STATS, 0x18), by kind.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Stats {
    Core {
        millivolts: u16,
        uptime: u32,
        /// Error flags the firmware raised.
        errors: u16,
        /// Packets waiting to go on the air.
        queue: u8,
    },
    Radio {
        /// dBm.
        noise_floor: i16,
        last_rssi: i8,
        last_snr: f32,
        /// Seconds on the air since it started, sending and receiving.
        tx_air_secs: u32,
        rx_air_secs: u32,
    },
    Packets {
        recv: u32,
        sent: u32,
        sent_flood: u32,
        sent_direct: u32,
        recv_flood: u32,
        recv_direct: u32,
        recv_errors: Option<u32>,
    },
}

impl Stats {
    pub fn parse(f: &[u8]) -> Option<Self> {
        if f.first() != Some(&0x18) {
            return None;
        }
        Some(match *f.get(1)? {
            0 => Self::Core {
                millivolts: u16_at(f, 2)?,
                uptime: u32_at(f, 4)?,
                errors: u16_at(f, 8)?,
                queue: *f.get(10)?,
            },
            1 => Self::Radio {
                noise_floor: i16_at(f, 2)?,
                last_rssi: f.get(4)?.cast_signed(),
                last_snr: f32::from(f.get(5)?.cast_signed()) / 4.0,
                tx_air_secs: u32_at(f, 6)?,
                rx_air_secs: u32_at(f, 10)?,
            },
            2 => Self::Packets {
                recv: u32_at(f, 2)?,
                sent: u32_at(f, 6)?,
                sent_flood: u32_at(f, 10)?,
                sent_direct: u32_at(f, 14)?,
                recv_flood: u32_at(f, 18)?,
                recv_direct: u32_at(f, 22)?,
                recv_errors: u32_at(f, 26),
            },
            _ => return None,
        })
    }
}

/// A contact the radio keeps (CONTACT, 0x03).
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "panel", derive(Serialize, ToSchema))]
pub struct Contact {
    /// Its public key, in hex.
    pub public_key: String,
    pub name: String,
    /// `chat`, `repeater`, `room` or `sensor`.
    pub node_type: String,
    pub favourite: bool,
    /// Hops of the way the radio knows to it; `null` when it knows none
    /// and floods.
    pub hops: Option<u8>,
    /// The way, a hop at a time, each hop the first bytes of a repeater's
    /// key, in hex.
    pub path: Vec<String>,
    /// Unix time of its last advert, by its own clock.
    pub last_advert: Option<u32>,
    pub lat: Option<f64>,
    pub lon: Option<f64>,
    /// Unix time the radio last changed it.
    pub lastmod: Option<u32>,
}

impl Contact {
    pub fn parse(f: &[u8]) -> Option<Self> {
        if !matches!(f.first(), Some(0x03 | 0x8A)) || f.len() < 144 {
            return None;
        }
        let path_len = f[35];
        let (hops, path) = if path_len == 0xFF {
            (None, Vec::new())
        } else {
            let (count, size) = (usize::from(path_len & 63), usize::from(path_len >> 6) + 1);
            let path = f[36..100]
                .chunks(size)
                .take(count)
                .map(hex::encode)
                .collect();
            (Some(path_len & 63), path)
        };
        let at = |v: u32| (v != 0).then_some(v);
        let place = position(i32_at(f, 136)?, i32_at(f, 140)?);
        Some(Self {
            public_key: hex::encode(&f[1..33]),
            node_type: node_type(f[33]).to_owned(),
            favourite: f[34] & 0x01 != 0,
            hops,
            path,
            name: text(&f[100..132]),
            last_advert: at(u32_at(f, 132)?),
            lat: place.map(|p| p.0),
            lon: place.map(|p| p.1),
            lastmod: u32_at(f, 144).and_then(at),
        })
    }
}

/// A packet the radio heard, as it logs it raw (LOG_RX_DATA, 0x88).
#[derive(Debug, Clone, PartialEq)]
pub struct Heard {
    pub snr: f32,
    pub rssi: i8,
    /// `flood`, `direct`, and with transport codes `transport_flood`,
    /// `transport_direct`.
    pub route: &'static str,
    /// What it carries: `TXT_MSG`, `ADVERT`... as the firmware names it.
    pub payload_type: &'static str,
    pub payload_version: u8,
    /// The hops it came through, each the first bytes of a repeater's
    /// key, in hex.
    pub path: Vec<String>,
    /// What it carries, as it went (encrypted, but for adverts).
    pub payload: Vec<u8>,
}

/// A packet's payload type, as the firmware names it.
pub fn payload_type(t: u8) -> &'static str {
    match t {
        0x00 => "REQ",
        0x01 => "RESPONSE",
        0x02 => "TXT_MSG",
        0x03 => "ACK",
        0x04 => "ADVERT",
        0x05 => "GRP_TXT",
        0x06 => "GRP_DATA",
        0x07 => "ANON_REQ",
        0x08 => "PATH",
        0x09 => "TRACE",
        0x0A => "MULTIPART",
        0x0B => "CONTROL",
        0x0F => "RAW_CUSTOM",
        _ => "UNKNOWN",
    }
}

impl Heard {
    pub fn parse(f: &[u8]) -> Option<Self> {
        if f.first() != Some(&0x88) || f.len() < 5 {
            return None;
        }
        let raw = &f[3..];
        let header = raw[0];
        let route_type = header & 0x03;
        let mut i = 1;
        if matches!(route_type, 0x00 | 0x03) {
            i += 4;
        }
        let path_len = *raw.get(i)?;
        i += 1;
        let (count, size) = (usize::from(path_len & 63), usize::from(path_len >> 6) + 1);
        if size > 3 || count * size > 64 {
            return None;
        }
        let path = raw
            .get(i..i + count * size)?
            .chunks(size)
            .map(hex::encode)
            .collect();
        i += count * size;
        Some(Self {
            snr: f32::from(f[1].cast_signed()) / 4.0,
            rssi: f[2].cast_signed(),
            route: match route_type {
                0x00 => "transport_flood",
                0x01 => "flood",
                0x02 => "direct",
                _ => "transport_direct",
            },
            payload_type: payload_type((header >> 2) & 0x0F),
            payload_version: header >> 6,
            path,
            payload: raw.get(i..)?.to_vec(),
        })
    }
}

/// The well known key of the Public channel every radio comes with: what
/// goes on it anybody reads.
pub const PUBLIC_CHANNEL_KEY: [u8; 16] = [
    0x8b, 0x33, 0x87, 0xe9, 0xc5, 0xcd, 0xea, 0x6a, 0xc9, 0xe5, 0xed, 0xba, 0xa1, 0x15, 0xcd, 0x72,
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn self_info_reads_as_the_firmware_writes_it() {
        let mut f = vec![0x05, 1, 22, 30];
        f.extend([0xab; 32]);
        f.extend(43_312_000i32.to_le_bytes());
        f.extend((-8_411_000i32).to_le_bytes());
        f.extend([1, 1, (2 << 4) | (1 << 2) | 2, 0]);
        f.extend(869_618u32.to_le_bytes());
        f.extend(62_500u32.to_le_bytes());
        f.extend([8, 8]);
        f.extend(b"Coruna base");
        let s = SelfInfo::parse(&f).unwrap();
        assert_eq!(s.name, "Coruna base");
        assert_eq!(s.node_type, "chat");
        assert_eq!((s.tx_power, s.max_tx_power), (22, 30));
        assert_eq!(s.public_key, "ab".repeat(32));
        assert_eq!((s.lat, s.lon), (Some(43.312), Some(-8.411)));
        assert_eq!(
            (
                s.telemetry_base,
                s.telemetry_location,
                s.telemetry_environment
            ),
            (2, 1, 2)
        );
        assert_eq!((s.frequency, s.bandwidth), (869.618, 62.5));
        assert_eq!((s.spreading_factor, s.coding_rate), (8, 8));
        assert!(SelfInfo::parse(&f[..40]).is_none());
    }

    #[test]
    fn device_info_takes_older_shorter_frames() {
        let mut f = vec![0x0D, 10, 175, 40];
        f.extend(123_456u32.to_le_bytes());
        let mut date = b"03 Dec 2026".to_vec();
        date.resize(12, 0);
        f.extend(date);
        let mut model = b"Heltec V4".to_vec();
        model.resize(40, 0);
        f.extend(model);
        let mut version = b"v1.11.0".to_vec();
        version.resize(20, 0);
        f.extend(version);
        f.extend([1, 1]);
        let d = DeviceInfo::parse(&f).unwrap();
        assert_eq!(d.max_contacts, Some(350));
        assert_eq!(d.model.as_deref(), Some("Heltec V4"));
        assert_eq!(d.firmware.as_deref(), Some("v1.11.0"));
        assert_eq!(
            (d.repeat, d.path_hash_mode, d.ble_pin_set),
            (Some(true), Some(1), Some(true))
        );
        let old = DeviceInfo::parse(&f[..2]).unwrap();
        assert_eq!((old.firmware_code, old.model), (10, None));
    }

    #[test]
    fn contacts_and_their_paths() {
        let mut f = vec![0x03];
        f.extend([0x11; 32]);
        f.extend([2, 1, (1 << 6) | 2]);
        let mut path = vec![0xaa, 0xbb, 0xcc, 0xdd];
        path.resize(64, 0);
        f.extend(path);
        let mut name = b"Punta Nariga".to_vec();
        name.resize(32, 0);
        f.extend(name);
        f.extend(1_780_000_000u32.to_le_bytes());
        f.extend([0; 8]);
        f.extend(1_780_000_100u32.to_le_bytes());
        let c = Contact::parse(&f).unwrap();
        assert_eq!(c.name, "Punta Nariga");
        assert_eq!(c.node_type, "repeater");
        assert!(c.favourite);
        assert_eq!(c.hops, Some(2));
        assert_eq!(c.path, ["aabb", "ccdd"]);
        assert_eq!((c.lat, c.lastmod), (None, Some(1_780_000_100)));
        f[35] = 0xFF;
        assert_eq!(Contact::parse(&f).unwrap().hops, None);
    }

    #[test]
    fn heard_packets_and_their_way() {
        // A flooded group text through two one-byte hops.
        let f = [
            0x88,
            26,
            (-90i8).cast_unsigned(),
            (0x05 << 2) | 0x01,
            2,
            0x4e,
            0x7a,
            0x11,
            0x22,
            0x33,
        ];
        let h = Heard::parse(&f).unwrap();
        assert_eq!(
            (h.snr, h.rssi, h.route, h.payload_type),
            (6.5, -90, "flood", "GRP_TXT")
        );
        assert_eq!(h.path, ["4e", "7a"]);
        assert_eq!(h.payload, [0x11, 0x22, 0x33]);
        // Transport codes before the path.
        let t = [0x88, 0, 0, (0x03 << 2), 1, 2, 3, 4, 0, 0x99];
        let h = Heard::parse(&t).unwrap();
        assert_eq!(
            (h.route, h.payload_type, h.path.len()),
            ("transport_flood", "ACK", 0)
        );
    }

    #[test]
    fn stats_by_kind() {
        let mut radio = vec![0x18, 1];
        radio.extend((-112i16).to_le_bytes());
        radio.extend([(-95i8).cast_unsigned(), 10]);
        radio.extend(30u32.to_le_bytes());
        radio.extend(400u32.to_le_bytes());
        assert_eq!(
            Stats::parse(&radio),
            Some(Stats::Radio {
                noise_floor: -112,
                last_rssi: -95,
                last_snr: 2.5,
                tx_air_secs: 30,
                rx_air_secs: 400
            })
        );
        assert!(Stats::parse(&[0x18, 7]).is_none());
    }
}
