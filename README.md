<div align="center">

<img src="assets/coresplitter-icon.svg" alt="Core Splitter" width="128" height="128">

# Core Splitter

**[MeshCore](https://meshcore.io) client multiplexer with cache**

*One radio, many companion clients, all seeing the same node.*

[![Release](https://img.shields.io/github/actions/workflow/status/ogarcia/coresplitter/release.yml?branch=master&style=for-the-badge&label=release&logo=githubactions&logoColor=white)](https://github.com/ogarcia/coresplitter/actions/workflows/release.yml)
[![Latest version](https://img.shields.io/github/v/release/ogarcia/coresplitter?style=for-the-badge&label=version&color=b7191c)](https://github.com/ogarcia/coresplitter/releases/latest)
[![License: GPL v3](https://img.shields.io/badge/license-GPL--3.0-b7191c?style=for-the-badge)](LICENSE)
<br>
[![Rust](https://img.shields.io/badge/Rust-single%20static%20binary-e66100?style=for-the-badge&logo=rust&logoColor=white)](#build)
[![SQLite](https://img.shields.io/badge/SQLite-bundled-003b57?style=for-the-badge&logo=sqlite&logoColor=white)](#how-it-works)
[![MeshCore companion protocol](https://img.shields.io/badge/MeshCore-companion%20protocol-e15a50?style=for-the-badge)](https://meshcore.io)
[![Radio over TCP · serial · BLE](https://img.shields.io/badge/radio-TCP%20%C2%B7%20serial%20%C2%B7%20BLE-b7191c?style=for-the-badge)](#usage)
[![Container image](https://img.shields.io/badge/container-ghcr.io-2496ed?style=for-the-badge&logo=docker&logoColor=white)](https://github.com/ogarcia/coresplitter/pkgs/container/coresplitter)

[How it works](#how-it-works) · [Usage](#usage) · [Container](#container) · [Test suite](#test-suite)

</div>

---

Core Splitter speaks the companion protocol on both sides: it connects to a
physical radio (serial, BLE, or TCP) and serves a TCP interface to multiple
concurrent companion clients. Contacts, channels, SELF_INFO and DEVICE_INFO
are cached in SQLite so cold reads don't hit the radio. Every client
sees the same state as the physical radio — the proxy acts as a **faithful
mirror**.

It can also be a MeshCore observer: what the radio hears, published to
MQTT brokers as the observers publish it, for
[Meshview Core](https://github.com/meshview/core), LetsMesh's analyzer and
the like (see [MQTT](#mqtt)).

Sibling of [Tastic Splitter](https://github.com/ogarcia/tasticsplitter),
which does the same for Meshtastic.

![The web panel's status view](assets/screenshots/status-dark.png)

<p align="center"><i>The optional <a href="#panel">web panel</a> ·
<a href="assets/screenshots/README.md">more screenshots</a></i></p>

## How it works

```
┌────────┐             ┌────────────────┐                    ┌──────────┐
│ Client │◄───────────►│  Core Splitter │◄──────────────────►│ Physical │
│ A      │     TCP     │  (proxy)       │   TCP/serial/BLE   │ Radio    │
├────────┤   0x3c/3e   │                │      meshcore      │ Node     │
│ Client │             │  ┌──────────┐  │                    │          │
│ B      │             │  │  SQLite  │  │                    │          │
└────────┘             │  │  cache   │  │                    │          │
                       │  └──────────┘  │                    │          │
                       └────────────────┘                    └──────────┘
```

1. Proxy connects to the physical radio and syncs contacts and channels
   into SQLite at startup (and again after each reconnect). The sync
   commands are queued through the same FIFO as client commands so their
   responses never interleave with a real client request.
2. Opens a TCP server for companion clients to connect to.
3. Client commands are served from cache when possible (SELF_INFO,
   DEVICE_INFO, GET_CONTACTS, GET_CHANNEL); the rest, battery included, are
   serialized through a FIFO queue and forwarded one at a time to the
   radio. The radio's reply is routed back to the originating client.
   A request the radio leaves unanswered for 15 seconds gets ERROR; if
   its reply turns up later it is dropped, so it never reaches the next
   request as if it were its answer.
   If the radio disconnects, any in-flight or queued client request is
   failed immediately with ERROR, every client connection is closed and
   the TCP frontend stops listening until the radio is back. MeshCore
   has no "device unavailable" frame, so the proxy behaves like an
   absent node rather than serving a radio it doesn't have.
4. Outgoing messages (SEND_MSG, SEND_CHAN_MSG): once the radio accepts
   the message (MSG_SENT for SEND_MSG, OK for SEND_CHAN_MSG), a
   synthetic CONTACT_MSG_RECV / CHANNEL_MSG_RECV is queued for the
   other clients, as in 5, so they see the message as if it had arrived
   over LoRa. If
   the radio rejects it or is unreachable, the originator gets the
   ERROR and nothing is echoed or persisted.
5. Incoming LoRa traffic: the radio pushes MESSAGES_WAITING (0x83) to
   every client; the first one to poll with GET_MSG retrieves the
   frame, and the proxy queues it for the rest, tells each
   MESSAGES_WAITING and serves it to their own GET_MSG, so every client
   sees inbound messages even though only one poll consumed it. A
   message is never written to an app unasked: a radio never does, and
   apps (the official one among them) drop one that comes on its own. A
   GET_MSG that waited behind another client's is answered from its
   queue first, so it never gets NO_MORE_MSGS with a message there.
6. Push events from the radio (ADVERTISEMENT, NEW_ADVERT, LOG_DATA,
   ...) go to everybody. When a push or an accepted command changes a
   contact on the radio (ADVERTISEMENT, PATH_UPDATE, ADD_UPDATE_CONTACT,
   RESET_PATH, IMPORT_CONTACT) the proxy queues a re-read of it so the
   cache keeps serving the radio's current frame. Late LoRa-delivery
   ACKs (0x82) are routed back to the original sender by `ack_code`.
7. Missed messages: every message clients see (incoming, or echoed
   from another client's send) is stored. A client is identified by
   the frontend port it connects to plus the app name in its
   APP_START (the app version is ignored, so updates keep the
   history). When a known client reconnects, the messages it missed
   are announced with MESSAGES_WAITING and served by its GET_MSG polls
   before the radio is asked, exactly as a radio returns messages
   queued while the app was away. Its own messages are never replayed
   to it. Two copies of the same app (e.g. two phones with the
   official app) look identical on one port; give each its own port
   with `--tcp-frontend-port 5000,5001`. What a never-seen client gets
   is set with `CORESPLITTER_NEW_CLIENT_BACKLOG`.

   A message counts as delivered only once the client sends a command
   after it: TCP delivers in order, so that proves the client read it.
   Just writing it to the connection proves nothing. A phone that drops
   off the WiFi or goes to sleep can leave a half-open connection that
   keeps accepting writes for minutes, and those messages would be lost
   for good. The flip side: what a client receives after its last
   command (usually nothing or one message; at most the traffic of the
   last few minutes if the app stayed silent) is sent again on its next
   connection. **If an app shows a duplicate right after reconnecting,
   this is the likely cause**: the copy arrived after the app's last
   command, and the proxy could not tell whether it was read.
8. Nobody connected: the radio only keeps 16 incoming messages until a
   client fetches them, and when full it starts dropping them. While no
   client is connected the proxy fetches them itself, on every
   MESSAGES_WAITING and every 30 seconds, and stores them for the
   clients' next connection. Turn it off with `--no-drain-offline` or
   `CORESPLITTER_DRAIN_OFFLINE=false`; the messages then stay on the
   radio for the next client to fetch.

## Requirements

- **Rust edition 2024** (requires Rust ≥ 1.85)
- **Linux** (primary target)
- **macOS**: reported working with the serial backend on macOS 26.5
  (rustc 1.95.0) without code changes; see
  [#1](https://github.com/ogarcia/coresplitter/issues/1). Not tested
  in CI.

## Build

Each [release](https://github.com/ogarcia/coresplitter/releases) has
static binaries for Linux on x86_64 and aarch64, ready to run, in three
flavours (with the web panel and MQTT, with MQTT alone, and the proxy
alone), and without BLE support (see [Releases](#releases)). To build it
yourself:

The default build excludes BLE support to avoid pulling in system
dependencies (`dbus-1` headers):

```bash
cargo build --release
```

The binary is at `target/release/coresplitter`. A build of your own says
`dev` as its version. Add `--features panel` for the web panel (see
[Panel](#panel)) and `--features mqtt` to publish what the radio hears
(see [MQTT](#mqtt)), or both, `--features panel,mqtt`. Stripped, the
binary is some 6 MB alone, 8 MB with MQTT, 11 MB with the panel and
13 MB with both.

### BLE support

BLE is behind the optional `ble` feature and requires `dbus-1`
development headers:

```bash
# Debian / Ubuntu
sudo apt install libdbus-1-dev pkg-config
cargo build --release --features ble

# Alpine
apk add dbus-dev
cargo build --release --features ble

# Fedora
sudo dnf install dbus-devel pkgconf-pkg-config
cargo build --release --features ble
```

## Usage

### TCP backend (development / production)

```bash
cargo run --release -- \
  --tcp-backend-host 192.168.1.100 \
  --tcp-backend-port 5050 \
  --tcp-frontend-port 5001 \
  --data-dir /var/lib/coresplitter
```

### Serial backend

```bash
cargo run --release -- \
  --serial /dev/ttyUSB0 \
  --baud 115200 \
  --tcp-frontend-port 5001
```

### BLE backend (requires Bluetooth hardware)

Requires building with `--features ble` (see [BLE support](#ble-support)):

```bash
cargo run --release --features ble -- \
  --ble 00:11:22:33:44:55 \
  --ble-pin 123456
```

### Environment variables

| Variable | Description |
|---|---|
| `CORESPLITTER_SERIAL_PORT` | Serial port path |
| `CORESPLITTER_BAUD_RATE` | Baud rate (default: 115200) |
| `CORESPLITTER_BLE_ADDRESS` | BLE device address |
| `CORESPLITTER_BLE_PIN` | BLE pairing PIN (default: 123456) |
| `CORESPLITTER_TCP_BACKEND_HOST` | Radio TCP host |
| `CORESPLITTER_TCP_BACKEND_PORT` | Backend TCP port (default: 5000) |
| `CORESPLITTER_TCP_FRONTEND_HOST` | Frontend TCP bind (default: 0.0.0.0) |
| `CORESPLITTER_TCP_FRONTEND_PORT` | Frontend TCP port(s), comma separated (default: 5000) |
| `CORESPLITTER_DATA_DIR` | Data directory (default: ./data) |
| `CORESPLITTER_LOG_LEVEL` | Log level: off, error, warn, info, debug, verbose |
| `CORESPLITTER_LOG_JSON` | Enable JSON event logging |
| `CORESPLITTER_RECORD_RADIO_RX` | Record all raw radio RX to database |
| `CORESPLITTER_DRAIN_OFFLINE` | Fetch the radio's messages while no client is connected (default: true) |
| `CORESPLITTER_MESSAGES_RETENTION_DAYS` | Days to keep stored messages, 0 = forever (default: 0) |
| `CORESPLITTER_RAW_RX_RETENTION_DAYS` | Days to keep raw_rx recordings, 0 = forever (default: 7) |
| `CORESPLITTER_CLIENTS_RETENTION_DAYS` | Days a client may stay away before it is forgotten, 0 = never (default: 180) |
| `CORESPLITTER_NEW_CLIENT_BACKLOG` | Messages replayed to a never-seen client: 0 = none, N = last N messages, Nh / Nd = last N hours / days (default: 0) |
| `CORESPLITTER_CONTACTS_RETENTION_DAYS` | Days a contact may be missing from the radio before it leaves the cache, 0 = never (default: 0) |
| `CORESPLITTER_STATS_RETENTION_DAYS` | Days to keep the panel's hourly figures, 0 = forever (default: 180; panel builds only) |
| `CORESPLITTER_PANEL_LISTEN` | Address of the [panel](#panel) (default: 127.0.0.1:5080; panel builds only) |
| `CORESPLITTER_PANEL_TOKEN` | Token the panel asks for; none = open (panel builds only) |
| `CORESPLITTER_NO_PANEL` | Don't serve the panel (panel builds only) |
| `CORESPLITTER_MQTT_BROKER` | [MQTT](#mqtt) brokers to publish to, comma separated (mqtt builds only) |
| `CORESPLITTER_MQTT_IATA` | The region in the topics, as `GAL` (mqtt builds only) |
| `CORESPLITTER_MQTT_OWNER` | The owner's public key, in the brokers' tokens (mqtt builds only) |
| `CORESPLITTER_MQTT_EMAIL` | The owner's email, in the brokers' tokens (mqtt builds only) |
| `CORESPLITTER_MQTT_POSITION` | Publish the radio's position in its status (mqtt builds only) |
| `CORESPLITTER_MQTT_STATUS_INTERVAL` | Seconds between the radio's statuses (default: 300; mqtt builds only) |

### Database maintenance

At startup and every 24 hours the proxy purges the SQLite database
according to the retention settings above, then returns the freed space
with an incremental vacuum.

- **Messages** are kept forever unless a retention is set; they then
  expire by local arrival time, not by the sender's timestamp, which
  can be arbitrarily wrong.
  A client offline for longer than the retention misses what was
  purged meanwhile.
- **Clients** (the identities used to replay missed messages) are
  forgotten after 180 days without connecting. One that comes back
  later is treated as new and gets `CORESPLITTER_NEW_CLIENT_BACKLOG`
  instead of everything it missed.
- **Contacts** are kept by default even when the radio no longer
  reports them: the cache is a safeguard against a node losing its
  contacts (firmware reflash, factory reset). With a retention set, a
  contact is only dropped if it was missing from the last full contact
  sync *and* the radio hasn't reported it for that many days. In that
  mode the maintenance pass also triggers a full sync, so that "last
  sync" stays recent on long-running proxies.
  Apps list the cache, so they may write to a contact the radio no
  longer holds (it overwrote it for a new one, or lost it). When the
  radio refuses a message, login, status, telemetry or binary request
  or a share for that reason (NOT_FOUND), the proxy puts the contact
  back from the cache (ADD_UPDATE_CONTACT, the frame as the radio last
  sent it) and sends the command again. A radio that is full and not
  set to overwrite the oldest refuses it, and so the command: the log
  says to make room.
- **Hourly figures** (panel builds only), behind the panel's charts, go
  after `CORESPLITTER_STATS_RETENTION_DAYS`.

### Panel

Built with `--features panel`, the binary also serves a web panel with
what only the splitter knows: the radio as it sees it (connected or
waiting to retry and why, firmware, its command queue, its battery and
storage, how busy the channel is and how loud, its channels and who can
read them: the public one, a hashtag one whose key comes from its name,
or one with a key of its own), the apps on each frontend port (where they
connect from, what they have yet to get), the contacts it caches (their
kind, path and last advert) and the messages it keeps, read as
conversations, reactions on the message they answer (to write, use an
app). What the radio says of itself is shown too, field by field (its
private key never), and any contact opens with everything the radio
keeps of it and the messages it sent.

It also keeps, in memory and only in this build, what went through since
it started: a log of the last 2000 frames between the apps, the splitter
and the radio, each decoded in a line, with what became of the commands
and, for the packets the radio heard, their type, route, hops, SNR and
RSSI; counters by packet type, hops, command and hour; and the splitter's
own activity, the last 1000 things it logged from INFO up (the radio
connecting or lost, apps coming and going, commands from the panel...),
whatever `--log-level` the console has.

Its charts (traffic, battery, channel use, airtime and noise) are the
exception: they are kept in the database too, an hour a row, for as long
as `--stats-retention-days` says (180 by default). After a restart they
go on from where they were, and a click on one opens it over longer
spans: a day, a week, 30 days, and 3 months, a year or all of it once
that much is kept; what it shows copies as columns for a spreadsheet,
and every hour kept downloads as CSV (`/api/v1/stats/history.csv`).
Hours the splitter was not running in are left empty, not counted as
quiet.

It needs no map tiles nor anything else from the Internet. It is at
`http://127.0.0.1:5080/` unless told otherwise; to reach it from other
machines, or not to serve it at all:

```bash
coresplitter --tcp-backend-host 192.168.1.100 --panel-listen 0.0.0.0:5080
coresplitter --tcp-backend-host 192.168.1.100 --no-panel
```

`--no-panel` wins over any address or token given. In the full
[container image](#container) the panel listens on every address of the
container (`CORESPLITTER_PANEL_LISTEN=0.0.0.0:5080`), so it is reached
only where port 5080 is published; `CORESPLITTER_NO_PANEL=true` turns
it off.

From it the radio can also be told to read its contacts and channels
again, set its clock, reboot, forget a contact or the path to it (none
of it goes on the air), and to send its advert, to the nodes that hear it
or flooded (which does). Its clock is read as it connects and every two
minutes, and shown going with how far it is from the splitter's; the
firmware only moves it forward, so a radio ahead stays ahead. How it
takes new contacts is shown too (AUTOADD_CONFIG: the kinds, the hops, and
whether, once full, a new node takes the place of the oldest contact), and
what it tells of its room: full, and how many nodes it left out since, or
the contacts it dropped to make room the last day. Its own console, the one the apps have, opens
in a window: a line goes, what the radio says comes back. The splitter's
database is looked after there too: its size and what it keeps, a copy to
download, its free space given back, old messages deleted and app
identities forgotten.

It keeps itself current: `/api/v1/events` streams what changes as it
changes (server-sent events), and the page reads again what it names.
Everything it shows comes from that HTTP API under `/api/v1`, documented
at `/api/docs` ([Scalar](https://scalar.com), served from the binary
itself: it needs no Internet) and described at `/api/openapi.json`.

Without a token the panel and its API are open to whoever reaches them:
leave it on `127.0.0.1`, which is why that is the default, or put a proxy
with its own authentication in front. With `--panel-token` (or
`CORESPLITTER_PANEL_TOKEN`) the panel asks for it on a login page, and
the API in the `X-Coresplitter-Token` header:

```bash
curl -H 'X-Coresplitter-Token: s3cret' http://127.0.0.1:5080/api/v1/radio
```

The reference and its document stay open: they tell how to ask, not what
the splitter knows.

### MQTT

Built with `--features mqtt`, the splitter can be a MeshCore observer:
every packet the radio hears goes to one or more MQTT brokers, as the
observers' firmware and bridges (meshcore-packet-capture,
meshcoretomqtt) publish it, for [Meshview
Core](https://github.com/meshview/core), LetsMesh's analyzer, CoreScope
and the like. No other program is needed beside it, and the apps keep
the radio as before.

```bash
coresplitter --tcp-backend-host 192.168.1.100 --mqtt-iata GAL \
  --mqtt-broker 'mqtts://user:password@mqtt.example.org,letsmesh-eu'
```

What goes, under `meshcore/<IATA>/<the radio's public key>/`:

- `packets`: each packet the radio logs as heard (its LOG_RX_DATA), with
  its bytes as they were on the air (`raw`), its SNR, RSSI and the
  firmware's score, its hash, type, route and lengths, and when it was
  heard. Whoever reads it decodes `raw` as the firmware does; the rest
  is there for those who read it.
- `status`, retained: `online`, with the radio's name, model, firmware,
  radio settings (`freq,bw,sf,cr`), whether it repeats and its stats
  (battery, uptime, noise floor, airtime, packets, errors), as it
  connects and every `--mqtt-status-interval` seconds (300 by default);
  `offline` when the radio goes, or the splitter stops. If the splitter
  goes without a word, the broker says `offline` for it: it is its will.
  Its position goes only with `--mqtt-position`.

A companion radio does not say what it sends, so only what it hears is
published, as the bridges of companions do.

Each broker is a URL: `mqtt://` and `mqtts://` (TLS) over TCP, on 1883
and 8883 by default; `ws://` and `wss://` over a WebSocket, on 80 and 443,
asking for `/mqtt` unless the URL has a path. A user and password go
before the host, percent-encoded. Options go after a `?`, separated by
`&`:

| Option | |
|---|---|
| `token` | A token the radio signs as the password, `v1_<KEY>` as the user, as LetsMesh's analyzer and the brokers like it want |
| `iata=XXX` | This broker's region, instead of `--mqtt-iata` |
| `prefix=x` | The topics' first part, `meshcore` by default |
| `version=5`, `version=3.1.1` | Only that version of MQTT; by default MQTT 5 is tried first and 3.1.1 after |

`letsmesh-eu` and `letsmesh-us` stand for LetsMesh's analyzer brokers
(`wss://mqtt-eu-v1.letsmesh.net/mqtt?token` and the American one), and
take the same options after their name. A private broker and LetsMesh's,
each in its own region:

```bash
coresplitter --tcp-backend-host 192.168.1.100 \
  --mqtt-broker 'wss://user:password@mqtt.example.org/?iata=GAL,letsmesh-eu?iata=VGO'
```

With `--mqtt-iata` they all go in that region but those that say their
own; a broker left with no region at all stops the splitter at the start,
saying which. The
token is a JWT signed with the radio's own key: the splitter has the
radio sign it (SIGN_START, SIGN_DATA, SIGN_FINISH), so the key never
leaves it. It says the radio's public key, the broker, when it was made
and when it ends (a day later, and a new one is made before), the
splitter's version, and the owner's key and email if given
(`--mqtt-owner`, `--mqtt-email`).

The region is that of the mesh, usually the IATA code of its nearest
airport; ask the broker's people which one they use. The panel shows
each broker, connected or why not, and what was published to it, in its
splitter section (`/api/v1/mqtt`).

### Running as a systemd service

Install the binary as `/usr/local/bin/coresplitter` and create
`/etc/systemd/system/coresplitter.service`:

```ini
[Unit]
Description=MeshCore client multiplexer with cache
Wants=network-online.target
After=network-online.target

[Service]
Type=exec
ExecStart=/usr/local/bin/coresplitter
EnvironmentFile=-/etc/coresplitter.conf
Environment=CORESPLITTER_DATA_DIR=/var/lib/coresplitter
DynamicUser=yes
StateDirectory=coresplitter
# Serial backend: grant access to the port (dialout on Debian/Ubuntu,
# uucp on Arch)
#SupplementaryGroups=dialout
Restart=on-failure

[Install]
WantedBy=multi-user.target
```

The configuration goes in `/etc/coresplitter.conf` using the
[environment variables](#environment-variables) above, for example:

```bash
CORESPLITTER_SERIAL_PORT=/dev/ttyUSB0
CORESPLITTER_TCP_FRONTEND_PORT=5000,5001
CORESPLITTER_MESSAGES_RETENTION_DAYS=365
```

Then enable it and follow the log:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now coresplitter
journalctl -u coresplitter -f
```

`DynamicUser` runs the proxy as a throwaway unprivileged user, and
`StateDirectory` gives it a persistent `/var/lib/coresplitter` for the
database. There is no need to restart the service when the radio goes
away: the proxy keeps retrying the connection on its own and stops
cleanly on `systemctl stop`.

## Test suite

### Integration tests

Run the proxy between a fake radio and test clients, on ephemeral ports.
The radio is `fake-meshcore`, from
[meshctl's fakes](https://meshctl.ogarcia.me/fakes.html): it plays the
firmware's companion protocol (contacts kept verbatim and listed one at a
time, the message queue and its 0x83, the v1/v3 message layouts), and the
tests drive it through its API: what it hears, a contact removed behind
the proxy's back, commands it answers late. Take it from a meshctl release
(`meshctl-fakes-*.tar.gz`) or build it in meshctl's repository with
`cargo build -p meshctl-fakes`, then put it on the `PATH` or point
`FAKE_MESHCORE` at it. Requires Python 3.12+; build the proxy first:

```bash
cargo build
FAKE_MESHCORE=/path/to/fake-meshcore python3 tools/test_proxy.py
```

All tests run sequentially against one proxy and one fake radio, spawned
for the run and cleaned up after it.

### Current tests (26 cases, 51 assertions)

| # | Test | Description |
|---|------|-------------|
| 1 | Multi-client concurrent | Two clients both receive SELF_INFO; one sends a message, the other is told MESSAGES_WAITING and gets it through its own GET_MSG, never unasked |
| 2 | SET_CHANNEL + persistence | Creates a channel, verifies SQLite persistence after reconnection |
| 3 | Injected channel msg via GET_MSG | The radio hears a channel message; the client gets its 0x83, polls with GET_MSG, gets CHANNEL_MSG_RECV (0x08) |
| 4 | Injected contact msg via GET_MSG | Same as #3 for CONTACT_MSG_RECV (0x07) |
| 5 | GET_MESSAGE polling | Client waits for 0x83, sends GET_MESSAGE, receives queued messages |
| 6 | Multiple messages in order | FIFO polling: two messages the radio heard come out in the order heard |
| 7 | Long message (>133 chars) | Two clients: one sends long text, the other gets it intact through its GET_MSG |
| 8 | Contact send (0x02) | Two clients: one sends SEND_MSG, the other gets the CONTACT_MSG_RECV through its GET_MSG |
| 9 | GET_MSG reply reaches all | Two clients; one polls via GET_MSG, the other gets the same frame through its own GET_MSG, never unasked |
| 10 | REMOVE_CONTACT purges cache | Removes a contact; the next cached GET_CONTACTS no longer lists it. One another app already removed from the radio (the radio answers ERROR) stays in the cache |
| 11 | Cached GET_CONTACTS mirrors radio | Cached CONTACT frames keep flags, path and lastmod; the `since` filter, START count and END lastmod follow the firmware |
| 10b | A contact only in the cache is put back | A message to the contact test 10 took from the radio is sent: the proxy puts it back first. One unknown to the cache too is refused |
| 12 | ADD_UPDATE_CONTACT refreshes cache | After the radio accepts a contact update, the cached list shows its new name, path and lastmod |
| 13 | Rejected send not echoed | SEND_CHAN_MSG to a slot past the radio's channels gets ERROR and no echo reaches the other client |
| 14 | Missed messages replayed | A client that was offline gets the message it missed through GET_MSG on reconnect, and only once |
| 15 | Own messages not replayed | A client that sends and disconnects does not get its own message back on reconnect |
| 16 | Same app on two ports | Two copies of the same app on different ports each get the missed message |
| 17 | TCP reconnection | Kills the fake radio: clients are closed and new connections refused; after reconnect GET_CHANNEL works |
| 18 | Resent message echoed once | A SEND_CHAN_MSG retried with the same timestamp reaches the other client only once |
| 19 | Radio queue fetched while offline | With no client connected the proxy fetches and stores the radio's messages; the app gets them when it reconnects |
| 20 | Late reply not misrouted | A GET_CONTACT_BY_KEY the radio answers after the in-flight timeout gets ERROR, and its late reply does not reach the request queued behind it |
| 21 | Unconfirmed message sent again | A client that gets a message and disconnects without sending another command gets it again on reconnect; once confirmed it is not sent again |
| 22 | Request jumps the sync | With the radio slow on GET_CHANNEL, a request sent while the proxy resyncs after reconnecting is answered at once instead of waiting behind the 40 channel reads |
| 23 | Message layout per version | A v1 and a v3 client get the same message in their own layout (0x07/0x08 vs 0x10/0x11); their DEVICE_QUERY never reaches the radio |
| 24 | Radio reboot | An app's CMD_REBOOT ("reboot" after the byte), then the panel's, reboot the fake radio: the app gets no answer, its connection closes, and the proxy comes back with the radio (the panel's only in panel builds; skipped with a fake that does not reboot) |
| 25 | MQTT | With mosquitto on a free port: the status goes `online`, retained, on `meshcore/TST/<KEY>/status`, and again with the radio's stats; an advert the radio hears goes to `packets` with its raw bytes, hash, signal and score; an app setting the radio's name leaves it online; the radio rebooting goes `offline` and back `online` (mqtt builds only, and only where `mosquitto` is installed) |
| 26 | Queued GET_MSG served | The radio slow on GET_MSG: a client's GET_MSG waiting behind another's, which brings the message, gets that message as its answer and no NO_MORE_MSGS (issue #4) |

### Fake radio

To try the proxy by hand, run the fake radio on its own (it listens on
5000, as a real one) and put the proxy in front of it; its panel, at
`http://127.0.0.1:5001/`, has its contacts talk:

```bash
fake-meshcore
```

For the serial backend, bridge a PTY to it; the serial and TCP links carry
the same frames:

```bash
socat pty,raw,echo=0,link=/tmp/ttyFAKE tcp:127.0.0.1:5000
coresplitter --serial /tmp/ttyFAKE
```

## Container

The image comes in three flavours:

- **full**, with the [web panel](#panel) listening on port 5080 of the
  container (publish it to reach it, and give it a token if it is reached
  by more than you) and [MQTT](#mqtt);
- **mqtt**, the proxy and MQTT, without the panel;
- **slim**, the proxy alone, a binary half the size of the full one.

| Tag | Flavour |
| --- | --- |
| `latest`, `master`, `12` | full (`master` is an alias of `latest`, kept for those who follow it) |
| `mqtt`, `12-mqtt` | mqtt |
| `slim`, `12-slim` | slim |

A multi-stage `Containerfile` is included. Built locally, it compiles the
binary from source; the full flavour is the default, `--target mqtt` and
`--target slim` build the others:

```bash
docker build -t coresplitter -f Containerfile .
docker build --target mqtt -t coresplitter:mqtt -f Containerfile .
docker build --target slim -t coresplitter:slim -f Containerfile .
docker run --rm coresplitter --help
```

Each release compiles static musl binaries of every flavour for amd64 and
arm64 on native runners (with a cargo cache) and injects them with
`--build-arg BUILDER=prebuilt`, publishing the multi-arch images to
`ghcr.io/ogarcia/coresplitter`. Base image versions live in
`versions.env`.

### Serial device in a rootless container

To use a radio on USB from rootless Podman, pass the device in and keep
your supplementary groups. Serial ports are usually `root:uucp` (Arch) or
`root:dialout` (Debian/Ubuntu) with mode `0660`, and rootless Podman drops
your groups inside the container by default, so even if your user is in
that group the proxy gets `failed to open serial port: Permission denied`.
`--group-add keep-groups` (crun runtime) keeps them.

As a Quadlet user unit (`~/.config/containers/systemd/coresplitter.container`):

```ini
[Unit]
Description=MeshCore client multiplexer with cache

[Container]
Image=ghcr.io/ogarcia/coresplitter:latest
# The by-id link survives the port coming back as ttyUSB1
AddDevice=/dev/serial/by-id/your-device-id:/dev/ttyUSB0
GroupAdd=keep-groups
Environment=CORESPLITTER_SERIAL_PORT=/dev/ttyUSB0
PublishPort=5000:5000
# The panel (full image); leave it out not to reach it from outside
PublishPort=127.0.0.1:5080:5080
Volume=coresplitter.volume:/var/lib/coresplitter

[Service]
Restart=always

[Install]
WantedBy=default.target
```

With plain `podman run`: `--device /dev/ttyUSB0 --group-add keep-groups`.

`ls -l /dev/serial/by-id/` lists your device ids. If the port still
can't be opened, run the container as root inside (`User=0` and
`Group=0`, or `--user 0:0`); Docker may need it, since it has no
`keep-groups`.

## Releases

Every push to `master` that changes the program is a release: versions are
a plain number that goes up by one each time (`1`, `2`, `3`…), as
systemd's. Once the checks pass, CI tags it, publishes a GitHub release
with static binaries for `x86_64-unknown-linux-musl` and
`aarch64-unknown-linux-musl` (and their `SHA256SUMS`) and the commits
since the last one, and pushes its container images. Binaries and images
come with the web panel and MQTT (`coresplitter-12-<target>.tar.gz`,
image `latest`), with MQTT alone (`coresplitter-12-mqtt-<target>.tar.gz`,
image `mqtt`) and as the proxy alone
(`coresplitter-12-slim-<target>.tar.gz`, image `slim`).
`coresplitter --version` says which version a binary is.

The release binaries and the images are built without BLE support, which
links against the system's D-Bus library: for BLE, build it yourself (see
[BLE support](#ble-support)).

Pushes that only touch the docs, the tests or the tools make no release.
One can be made by hand from the Actions tab (*Release*, *Run workflow*).

## Project status

- **TCP backend**: tested against a real radio (Heltec V3, firmware v1.15.0)
- **Serial backend**: implemented, pending hardware test
- **BLE backend**: implemented, pending hardware test
- **Tests**: 43/43 PASS (23 cases) on TCP backend against meshctl's fake radio
