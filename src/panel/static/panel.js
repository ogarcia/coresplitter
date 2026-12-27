// The panel: reads the API and draws it, again whenever the event stream
// says something changed. Every text that comes from the mesh (names,
// messages) goes in as text, never as HTML: anyone can name a node.
"use strict";

const API = "/api/v1";
// The most a kind of change is drawn again: once per this many ms.
const REDRAW_MS = 1000;

const $ = (id) => document.getElementById(id);

function el(tag, props = {}, ...children) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(props)) {
    if (key === "style") node.style.cssText = value;
    else if (key in node) node[key] = value;
    else node.setAttribute(key, value);
  }
  for (const child of children.flat()) {
    if (child == null || child === false) continue;
    node.append(child instanceof Node ? child : String(child));
  }
  return node;
}

async function api(path) {
  const response = await fetch(API + path, { credentials: "same-origin" });
  // The token changed, or the cookie went: the page asks for it again.
  if (response.status === 401) {
    location.reload();
    throw new Error("unauthorized");
  }
  if (!response.ok) throw new Error(`${path}: ${response.status}`);
  return response.json();
}

// Do something through the API: the answer, or its error, said in the
// header. Returns whether it worked.
const REFUSALS = {
  radio_down: "the radio is not up",
  unknown_contact: "the radio does not have that contact",
  unknown_client: "no such app remembered",
  no_self_info: "the radio has not said who it is yet",
  bad_key: "that is not a public key",
  bad_line: "a line is some text of 160 bytes at most",
  core_unavailable: "the splitter did not answer",
  database: "the database failed, see the log",
};

let saidTimer;
function said(text, tone = "") {
  $("said").textContent = text;
  $("said").className = `said ${tone}`;
  clearTimeout(saidTimer);
  saidTimer = setTimeout(() => ($("said").textContent = ""), 8000);
}

async function act(method, path, done) {
  try {
    const response = await fetch(API + path, { method, credentials: "same-origin" });
    if (response.status === 401) return location.reload(), false;
    const body = response.status === 204 ? {} : await response.json().catch(() => ({}));
    if (!response.ok) {
      said(`✗ ${REFUSALS[body.error] || body.error || response.status}`, "bad");
      return false;
    }
    said(`✓ ${typeof done === "function" ? done(body) : done}`, "ok");
    return true;
  } catch (e) {
    said(`✗ ${e.message}`, "bad");
    return false;
  }
}

// --- Time ---

const now = () => Math.floor(Date.now() / 1000);

function ago(unix) {
  if (!unix) return "never";
  const s = Math.max(0, now() - unix);
  if (s < 60) return `${s}s ago`;
  if (s < 3600) return `${Math.floor(s / 60)}m ago`;
  if (s < 86400) return `${Math.floor(s / 3600)}h ago`;
  return `${Math.floor(s / 86400)}d ago`;
}

function inSecs(unix) {
  const s = Math.max(0, unix - now());
  return s < 60 ? `in ${s}s` : `in ${Math.floor(s / 60)}m ${s % 60}s`;
}

// Hours and minutes, 24 h: 11:32.
const hm = (unix) => new Date(unix * 1000).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", hourCycle: "h23" });

function clock(unix) {
  const d = new Date(unix * 1000);
  const today = new Date().toDateString() === d.toDateString();
  const time = d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23" });
  return today ? time : `${d.toLocaleDateString([], { day: "numeric", month: "short" })} ${time}`;
}

// The radio's clock, as it goes now, in minutes: the time if it is less
// than a day off (and the day, if not today), the day alone if it is more.
function radioTime() {
  const d = new Date((now() + radio.clock.ahead) * 1000), today = new Date();
  const time = d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", hourCycle: "h23" });
  const year = d.getFullYear() === today.getFullYear() ? {} : { year: "numeric" };
  const day = d.toLocaleDateString([], { day: "numeric", month: "short", ...year });
  if (Math.abs(radio.clock.ahead) >= 86400) return day;
  return d.toDateString() === today.toDateString() ? time : `${day} ${time}`;
}

// How far off: the two largest units at most.
function offBy(far) {
  if (far < 60) return `${far}s`;
  if (far < 3600) return `${Math.round(far / 60)}m`;
  if (far < 86400) return duration(far).replace(/ 0m$/, "");
  return `${Math.round(far / 86400)}d`;
}

// How far the radio's clock is from the splitter's, on one line. To set
// it, the clock command (t).
function radioClock() {
  const c = radio.clock;
  if (!c) return el("span", { className: "one-line dim" }, "not read yet");
  const told = `Read ${ago(c.at)}`;
  const off = c.ahead, far = Math.abs(off);
  const said = far <= 2 ? el("span", { className: "ok" }, "in step")
    : el("span", { className: far < 60 ? "dim" : "warn" }, `${offBy(far)} ${off > 0 ? "ahead" : "behind"}`);
  return el("span", { className: "one-line", title: far <= 2 ? told : `${told}. To set it, t` },
    el("span", { id: "rd-clock" }, radioTime()), " · ", said);
}

function duration(secs) {
  const d = Math.floor(secs / 86400), h = Math.floor(secs / 3600) % 24, m = Math.floor(secs / 60) % 60;
  if (d) return `${d}d ${h}h`;
  if (h) return `${h}h ${m}m`;
  return `${m}m ${secs % 60}s`;
}

// How long since: 2h 14m.
function since(unix) {
  return duration(Math.max(0, now() - unix)).replace(/ \d+s$/, "");
}

function bytes(n) {
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KiB`;
  return `${(n / 1024 / 1024).toFixed(1)} MiB`;
}

const plural = (n, one, many = `${one}s`) => `${n} ${n === 1 ? one : many}`;

// Words said one after the other, the empty ones left out: a count of
// none, too, as `n && "n things"` gives it.
function joined(...parts) {
  return parts.filter((p) => p != null && p !== false && p !== "" && p !== 0).flatMap((p, i) => (i ? [" · ", ...[p].flat()] : [p].flat()));
}

const kv = (rows) => rows.filter(Boolean).flatMap(([k, v]) => [el("dt", {}, k), el("dd", {}, v)]);
const line = (...cells) => el("div", { className: "line-row" }, ...cells);

// The first lines of a long list, and one more that says how many are left
// out and on which page they all are.
function fewOf(lines, most, page, n = "n") {
  if (lines.length <= most) return lines;
  const shown = lines.slice(0, most - 1);
  shown.push(el("a", { className: "line-row more-lines", href: `#${page}`, onclick: (e) => (e.preventDefault(), show(page)) },
    el("span", { className: `faint ${n}` }, "…"), el("span", { className: "name" }, `${lines.length - shown.length} more`),
    el("span", { className: "dim" }, `on the ${page} page`)));
  return shown;
}
const lastOf = (list) => list?.[list.length - 1];
// A big figure and what it is.
const figure = (v, k, title = "") => el("div", { title }, el("div", { className: "big" }, v), el("div", { className: "dim" }, k));

// --- Nodes, as the MeshCore apps tell them apart: by public key ---

// The contacts the radio keeps, by public key in hex.
const contacts = new Map();

// A node's colour: the first three bytes of its public key as red, green
// and blue, under black or white letters by how bright that is; the
// stylesheet keeps it within a lightness and chroma of its own for each
// theme. A name with no key known gets one from its letters.
function nodeStyle(key) {
  const hex = /^[0-9a-f]{6}/i.test(key || "") ? key.slice(0, 6) : nameHash(key || "");
  const [r, g, b] = [0, 2, 4].map((i) => parseInt(hex.slice(i, i + 2), 16));
  const bright = (r * 0.299 + g * 0.587 + b * 0.114) / 255 > 0.5;
  return `--node-bg: #${hex}; --node-fg: ${bright ? "#000000" : "#ffffff"}`;
}

// Six hex digits from a text (FNV-1a), for a name with no key.
function nameHash(text) {
  let h = 0x811c9dc5;
  for (const c of text) h = Math.imul(h ^ c.codePointAt(0), 0x01000193) >>> 0;
  return (h & 0xffffff).toString(16).padStart(6, "0");
}

// Two letters for a node: an emoji it starts with, as the apps show it;
// else its words' first, or its first two; or its key's first four digits.
function initials(name, key) {
  const text = (name || "").trim();
  const emoji = text.match(/^\p{Extended_Pictographic}️?/u);
  if (emoji) return emoji[0];
  // Words that are only emoji or signs say nothing of who it is.
  const words = text.split(/\s+/).filter((w) => /[\p{L}\p{N}]/u.test(w));
  if (!words.length) return (key || "????").slice(0, 4);
  const letters = words.length > 1 ? [...words[0]][0] + [...words[1]][0] : [...words[0]].slice(0, 2).join("");
  return letters.charAt(0).toUpperCase() + letters.slice(1);
}

function avatar(key, name) {
  const text = initials(name, key);
  const node = el("span", {
    className: `avatar${/[\p{L}\p{N}]/u.test(text) ? "" : " emoji"}`,
    title: `${name || shortKey(key)}${contacts.has(key) ? " · click to see it" : ""}`,
    style: nodeStyle(key || name),
  }, text);
  if (key) node.dataset.node = key;
  return node;
}

// A key as the apps show it short: its first four bytes.
const shortKey = (key) => (key ? `${key.slice(0, 8)}…` : "?");
// The contact a key's first bytes are of, as a message names its sender.
const byPrefix = (prefix) => (prefix ? [...contacts.values()].find((c) => c.public_key.startsWith(prefix)) : null);

// Text off the mesh may carry control characters a browser paints as
// nothing. The bell (alert) shows as one; the rest as their pictures.
const shown = (text) => text.replace(/[\x00-\x08\x0b-\x1f\x7f]/g,
  (c) => (c === "\x07" ? "🔔" : c === "\x7f" ? "␡" : String.fromCharCode(0x2400 + c.charCodeAt(0))));

const KINDS = { chat: "chat", repeater: "repeater", room: "room server", sensor: "sensor" };
const hopsSaid = (hops) => (hops == null ? "flood" : hops === 0 ? "direct" : plural(hops, "hop"));

// --- Sections ---

const TABS = ["status", "radio", "contacts", "traffic", "chat", "splitter"];
let current = "status";
// Whether the conversation open is read at its end, so that it opens there
// and follows what comes. Only scrolling it while it is shown changes it: a
// hidden pane has no height to measure, nor to scroll to the end of.
let chatAtEnd = true;

// The keys each section answers to, said at the foot of the page.
const KEYS = {
  status: [["1–6", "sections"], ["o", "ours"], ["?", "settings & keys"]],
  radio: [["1–6", "sections"], ["[ ]", "previous · next part"], ["/", "find"], ["q", "share"], ["r t a f c b", "commands"], ["?", "settings & keys"]],
  contacts: [["1–6", "sections"], ["/", "find"], ["j k", "move"], ["o", "order by"], ["enter", "all of it"], ["q", "share"], ["?", "settings & keys"]],
  traffic: [["1–6", "sections"], ["/", "a code's"], ["j k", "move"], ["enter", "open it"], ["o", "ours"], ["p", "pause"], ["?", "settings & keys"]],
  chat: [["1–6", "sections"], ["/", "find"], ["j k", "previous · next"], ["?", "settings & keys"]],
  splitter: [["1–6", "sections"], ["/", "find"], ["p", "pause"], ["?", "settings & keys"]],
};

function show(tab) {
  if (!TABS.includes(tab)) tab = "status";
  current = tab;
  for (const button of document.querySelectorAll("[data-tab]")) {
    button.setAttribute("aria-selected", String(button.dataset.tab === tab));
  }
  for (const section of document.querySelectorAll("main > section")) section.hidden = section.id !== tab;
  if (tab === "chat" && chatAtEnd) $("chat-lines").scrollTop = $("chat-lines").scrollHeight;
  if (location.hash !== `#${tab}`) history.replaceState(null, "", `#${tab}`);
  $("keys").replaceChildren(el("div", { className: "keys" }, ...KEYS[tab].map(([key, what]) => el("span", {}, el("kbd", {}, key), ` ${what}`))),
    el("button", { type: "button", className: "version", title: "About", onclick: () => openSettings("about") }, VERSION));
  document.body.classList.remove("scrolled");
  $("where").textContent = `/ ${document.querySelector(`[data-tab="${tab}"] .short`).textContent}`;
  $("main").scrollTop = 0;
  footReached = false;
  if (tab === "status") drawStatus();
  if (tab === "radio") drawRadio();
  placeFoot();
}

const VERSION = `coresplitter ${$("version-said").textContent}`;

for (const button of document.querySelectorAll("[data-tab]")) {
  button.addEventListener("click", () => (show(button.dataset.tab), refreshShown()));
}
document.addEventListener("keydown", (e) => {
  // Esc in a box empties it, and then leaves it.
  if (e.key === "Escape" && e.target.matches("input[type=search], input[type=text]") && !e.target.closest("dialog")) {
    if (e.target.value) {
      e.target.value = "";
      e.target.dispatchEvent(new Event("input"));
    } else e.target.blur();
    return;
  }
  // In chat, as in meshctl's fake: alt and the arrows open the one before
  // or after, from anywhere but a window.
  if (current === "chat" && !e.target.closest("dialog")) {
    if (e.altKey && (e.key === "ArrowUp" || e.key === "ArrowDown")) {
      e.preventDefault();
      $("chat-find").blur();
      return stepChat(e.key === "ArrowDown" ? 1 : -1);
    }
  }
  if (e.ctrlKey || e.metaKey || e.altKey || e.target.closest("input, textarea, select, dialog")) return;
  if (e.key === "," || e.key === "?") {
    e.preventDefault();
    openSettings();
    return;
  }
  if (current === "status" && e.key === "o") {
    $("st-ours").click();
    return;
  }
  if (current === "contacts") {
    if (e.key === "/") {
      e.preventDefault();
      $("contacts-filter").focus();
      return;
    }
    if (e.key === "j" || e.key === "ArrowDown") return e.preventDefault(), stepContact(1);
    if (e.key === "k" || e.key === "ArrowUp") return e.preventDefault(), stepContact(-1);
    if (e.key === "o") return orderBy(ORDERS[(ORDERS.indexOf(sort.key) + 1) % ORDERS.length]);
    if (chosen != null && contacts.has(chosen)) {
      // Not let through: the same Enter would press the dialog's close.
      if (e.key === "Enter") return e.preventDefault(), showContact(chosen);
      if (e.key === "c" && messages.some((m) => chatOf(m).id === chatIdOf(chosen))) return chatWith(chosen);
      if (e.key === "Delete") return forgetContact(chosen);
      if (e.key === "q") return openShare(chosen);
    }
  }
  if (current === "splitter") {
    if (e.key === "/") {
      e.preventDefault();
      $("a-find").focus();
      return;
    }
    if (e.key === "p") return $("a-live").click();
  }
  if (current === "chat") {
    if (e.key === "/") {
      e.preventDefault();
      $("chat-find").focus();
      return;
    }
    // The arrows alone scroll the conversation.
    if (e.key === "j") return stepChat(1);
    if (e.key === "k") return stepChat(-1);
  }
  if (current === "traffic") {
    if (e.key === "/") {
      e.preventDefault();
      $("f-code").focus();
      return;
    }
    if (e.key === "j" || e.key === "ArrowDown") return e.preventDefault(), stepFrame(1);
    if (e.key === "k" || e.key === "ArrowUp") return e.preventDefault(), stepFrame(-1);
    if (e.key === "p") return $("f-live").click();
    if (e.key === "o") return $("f-ours").click();
    if (e.key === "Enter" && chosenSeq != null) return e.preventDefault(), showFrame(chosenSeq);
  }
  if (current === "radio") {
    if (e.key === "/") {
      e.preventDefault();
      $("radio-find").focus();
      return;
    }
    if (e.key === "[" || e.key === "]") return stepPart(e.key === "]" ? 1 : -1);
    if (e.key === "q") return openShare();
    const command = { r: "resync", t: "time", a: "advert", f: "flood", c: "console", b: "reboot" }[e.key];
    if (command) return document.querySelector(`#radio [data-do="${command}"]`).click();
  }
  const tab = TABS[Number(e.key) - 1];
  if (tab && e.key !== "0") show(tab), refreshShown();
});

// On a phone the foot comes up near the end of the page and stays there while
// lines arrive, so they never push it from under a finger; going back up puts
// it away. A page too short to scroll has it from the start.
let footReached = false, settleUntil = 0, settleFrom = 0;
function placeFoot(up) {
  const main = $("main"), left = main.scrollHeight - main.clientHeight - main.scrollTop;
  if (main.scrollTop > 0 && left < 160) footReached = true;
  else if (up) footReached = false;
  const shown = footReached || main.scrollHeight <= main.clientHeight + 160;
  if (shown !== document.body.classList.contains("foot")) settle();
  document.body.classList.toggle("foot", shown);
}
function settle() {
  settleUntil = performance.now() + 300;
  settleFrom = $("main").scrollTop;
}
const growing = new ResizeObserver(() => placeFoot(false));
for (const section of document.querySelectorAll("main > section")) growing.observe(section);

// A box with a scroll of its own draws a line on top once scrolled, where
// what went under it is cut.
for (const box of document.querySelectorAll(".links-box")) {
  box.addEventListener("scroll", () => box.classList.toggle("scrolled", box.scrollTop > 0), { passive: true });
}

// On a phone the tabs go away while reading down, and come back going up.
// While they or the foot slide, the page moves under the reader: what the
// scroll does then is the layout's, not theirs.
let lastScroll = 0, lastEnd = 0;
$("main").addEventListener("scroll", () => {
  const main = $("main"), top = main.scrollTop, end = main.scrollHeight - main.clientHeight;
  // The page grew or shrank under the reader: the browser kept their place.
  const clamped = end !== lastEnd;
  lastEnd = end;
  if (clamped || performance.now() < settleUntil) {
    // The layout moves the page less than a tab bar or a foot; a reader
    // going up moves it more.
    placeFoot(!clamped && settleFrom - top > 60);
    lastScroll = top;
    // At the top of the page the tabs are always there.
    if (top <= 48) document.body.classList.remove("scrolled");
    return;
  }
  if (Math.abs(top - lastScroll) < 8) return placeFoot(false);
  const down = top > lastScroll;
  lastScroll = top;
  placeFoot(!down);
  const hide = down && top > 48;
  if (hide !== document.body.classList.contains("scrolled")) settle();
  document.body.classList.toggle("scrolled", hide);
}, { passive: true });

// --- Settings: this browser's, the keys, the API ---

function openSettings(part) {
  for (const block of document.querySelectorAll(".keyblock")) block.classList.toggle("here", block.dataset.for === current);
  if (!$("settings").open) $("settings").showModal();
  if (part) $(part).scrollIntoView({ block: "start" });
}
$("settings-open").addEventListener("click", () => openSettings());
$("settings-close").addEventListener("click", () => $("settings").close());
$("settings").addEventListener("click", (e) => e.target === $("settings") && $("settings").close());

// What this browser keeps: the theme, the filters, the part shown.
const kept = {
  get: (key) => {
    try {
      return localStorage.getItem(`coresplitter.${key}`);
    } catch {
      return null;
    }
  },
  set: (key, value) => {
    try {
      if (value == null || value === "") localStorage.removeItem(`coresplitter.${key}`);
      else localStorage.setItem(`coresplitter.${key}`, value);
    } catch {}
  },
};

// The theme: the system's, light or dark, kept in this browser.
function setTheme(theme) {
  if (theme === "auto") delete document.documentElement.dataset.theme;
  else document.documentElement.dataset.theme = theme;
  for (const input of document.querySelectorAll("#theme-choice input")) input.checked = input.value === theme;
  kept.set("theme", theme === "auto" ? null : theme);
}
for (const input of document.querySelectorAll("#theme-choice input")) {
  input.addEventListener("change", () => input.checked && setTheme(input.value));
}
setTheme(document.documentElement.dataset.theme || "auto");

// --- Radio ---

// Each state as the bar says it, and shorter for a phone's.
const STATES = {
  up: ["● up", "ok", "● up"],
  syncing: ["◐ reading its contacts", "warn", "◐ reading"],
  connecting: ["◌ connecting", "warn", "◌ connecting"],
  waiting: ["○ waiting to retry", "bad", "○ retrying"],
};

let radio = null;

async function loadRadio() {
  radio = await api("/radio");
  const [label, tone, short] = STATES[radio.state] || [radio.state, "", radio.state];
  const up = radio.state === "up" && radio.up_since ? ` ${since(radio.up_since)}` : "";
  $("radio-tag").replaceChildren(el("span", { className: "long" }, label + up), el("span", { className: "short" }, short + up));
  $("radio-tag").title = label + up;
  $("radio-tag").className = tone;
  const me = radio.self;
  $("node-avatar").replaceChildren(me ? avatar(me.public_key, me.name) : "");
  $("node-name").textContent = me?.name || "…";
  $("node-id").textContent = me ? shortKey(me.public_key) : "";
  if (me?.name) document.title = `${me.name} · coresplitter`;
  drawRadio();
  drawStatus();
}

// The radio's LoRa settings in a line: 869.618 MHz · 62.5 kHz · SF8 · CR8.
// LoRa's own shorthand, to keep to one line: 869.618 MHz · SF8 BW62.5 CR8.
function lora(me) {
  if (!me) return "";
  return `${me.frequency.toFixed(3)} MHz · SF${me.spreading_factor} BW${me.bandwidth} CR${me.coding_rate}`;
}

// The same, in a row: if it is ever too long, cut, the whole as its title.
const loraRow = (me) => (me ? el("span", { className: "one-line",
  title: `${me.frequency.toFixed(3)} MHz, ${me.bandwidth} kHz wide, spreading factor ${me.spreading_factor}, coding rate 4/${me.coding_rate}` }, lora(me)) : "—");

// The battery in volts, as the radio said it last.
const volts = (mv) => (mv ? `${(mv / 1000).toFixed(2)} V` : "—");
const storage = (b) => (b?.total_kb ? `${b.used_kb} of ${b.total_kb} KB` : "—");
const hasPlace = (me) => me && (me.lat || me.lon);

// A node as a contact, the radio's own when none is given: its QR code and
// link, over the page.
const QR_ICON = `<svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><rect x="4" y="4" width="6" height="6" rx="1"/><rect x="14" y="4" width="6" height="6" rx="1"/><rect x="4" y="14" width="6" height="6" rx="1"/><path d="M14 14h2v2h-2zM18 18h2v2h-2zM14 20v-2M20 14v2"/></svg>`;

const shareButton = (key) => el("button", {
  type: "button", className: "share", title: `Share ${key ? "this contact" : "this node"}: its QR code (q)`,
  "aria-label": `Share ${key ? "this contact" : "this node"}`, innerHTML: QR_ICON, onclick: () => openShare(key),
});

async function openShare(key = null) {
  const known = key == null ? null : contacts.get(key);
  $("contact-title").textContent = key == null ? "share this node" : `share ${known?.name || shortKey(key)}`;
  $("contact-qr").replaceChildren(el("p", { className: "faint" }, "…"));
  $("contact-url").textContent = "";
  $("contact-copy").hidden = true;
  if ($("node-dialog").open) $("node-dialog").close();
  if (!$("contact-dialog").open) $("contact-dialog").showModal();
  try {
    const share = await api(key == null ? "/radio/share" : `/contacts/${key}/share`);
    $("contact-qr").innerHTML = share.svg;
    $("contact-url").textContent = share.url;
    $("contact-copy").hidden = false;
  } catch {
    $("contact-qr").replaceChildren(el("p", { className: "faint" }, key == null
      ? "not yet: the radio has not said who it is"
      : "the radio no longer keeps it"));
  }
}

// In a contact's window, where no other opens over it: its link to copy,
// as the apps read it.
function shareLine(key) {
  const url = el("code", { className: "clip" }, "…");
  const copy = el("button", { type: "button", disabled: true }, "copy");
  api(`/contacts/${key}/share`).then((c) => {
    url.textContent = c.url;
    url.title = c.url;
    copy.disabled = false;
  }, () => (url.textContent = "no link: the radio no longer keeps it"));
  copy.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(url.textContent);
      copy.textContent = "copied";
    } catch {
      getSelection().selectAllChildren(url);
      copy.textContent = "selected";
    }
    setTimeout(() => (copy.textContent = "copy"), 2000);
  });
  return el("div", { className: "share-line" }, el("span", { className: "dim" }, "contact"), url, copy);
}

$("contact-close").addEventListener("click", () => $("contact-dialog").close());
$("contact-dialog").addEventListener("click", (e) => e.target === $("contact-dialog") && $("contact-dialog").close());
$("contact-copy").addEventListener("click", async () => {
  const url = $("contact-url").textContent;
  try {
    await navigator.clipboard.writeText(url);
    $("contact-copy").textContent = "copied";
  } catch {
    // Away from https or localhost the browser keeps the clipboard: the
    // link is selected instead, to copy by hand.
    getSelection().selectAllChildren($("contact-url"));
    $("contact-copy").textContent = "selected";
  }
  setTimeout(() => ($("contact-copy").textContent = "copy"), 2000);
});

// --- Channels ---

let channels = [];

async function loadChannels() {
  channels = await api("/channels");
  drawRadio();
  drawStatus();
  if (current === "chat") drawChats();
}

// A channel as the apps name it: a hashtag one with its #.
const channelTitle = (c) => (c ? (c.hashtag ? `#${c.name}` : c.name) : "?");
const channelOf = (index) => channels.find((c) => c.index === index);

// Who reads a channel, by its key.
function keySaid(c) {
  if (c.public) return el("span", { className: "warn", title: "The well known key of the public channel: anybody reads it" }, "public");
  if (c.hashtag) return el("span", { className: "dim", title: "Its key comes from its name: whoever knows the name reads it" }, "key from its name");
  return el("span", { className: "dim", title: "A key of its own: only who has it reads it" }, "own key");
}

// The radio's channels. MeshCore keeps up to 40: given how many to show at
// most, the rest are told in one line that leads to the radio page.
function channelLines(most = Infinity) {
  if (!channels.length) return [el("p", { className: "faint" }, "not known yet")];
  return fewOf(channels.map((c) => line(el("span", { className: "faint n" }, String(c.index)),
    el("span", { className: "name", title: channelTitle(c) }, channelTitle(c)), keySaid(c))), most, "radio");
}

// --- Radio: on one side what matters of it at a glance, in places that
// stay put; on the other what it says of itself, by part.

const PARTS = ["node", "device", "stats"];
let radioPart = kept.get("radio-part");
if (!PARTS.includes(radioPart)) radioPart = "node";

// --- The radio's room for contacts ---

// How many contacts it holds, of how many: its own count once read.
function heldSaid() {
  const n = radio?.contacts?.on_radio ?? contacts.size, dev = radio?.device;
  return dev ? `${n} of ${dev.max_contacts}` : String(n);
}

// Who it dropped to make room, the last few, newest first.
function replacedSaid(list) {
  const last = list.slice(-5).reverse().map((x) => `${contacts.get(x.public_key)?.name || shortKey(x.public_key)} at ${hm(x.at)}`);
  return `Dropped to make room for new ones, the last day: ${last.join(", ")}${list.length > 5 ? "…" : ""}`;
}

// Its contacts on one line: how many, and whether it is full, left out
// whom, or made room.
function roomSaid() {
  const r = radio?.contacts;
  if (r?.full) {
    return el("span", { className: "one-line", title: `Full since ${hm(r.full.since)}: the nodes heard for the first time are not added, ` +
      `${plural(r.full.left_out, "node")} left out since. Remove contacts${r.autoadd ? ", or have it overwrite the oldest" : ""}.` },
      heldSaid(), " · ", el("span", { className: "warn" }, `full, ${r.full.left_out} left out`));
  }
  if (r?.replaced?.length) {
    return el("span", { className: "one-line", title: replacedSaid(r.replaced) },
      heldSaid(), " · ", el("span", { className: "dim" }, `${r.replaced.length} replaced`));
  }
  return heldSaid();
}

// How it adds the nodes it hears, as a card's rows.
function newContactsRows(me) {
  const r = radio?.contacts, a = r?.autoadd;
  const kinds = a ? ["chat", "repeater", "room", "sensor"].filter((k) => a[k]) : [];
  const hops = (h) => (h === 0 ? "any" : h === 1 ? "heard straight only" : `up to ${h - 1}`);
  return [
    ["added", me.manual_add_contacts ? "by hand" : "on their own, when heard", "Whether an advert heard adds its node to the contacts"],
    me.manual_add_contacts && a ? ["on their own anyway", kinds.length ? kinds.join(", ") : "none", "The kinds still added when heard, with contacts added by hand"] : null,
    a ? ["hops away", hops(a.max_hops), "How far a node may be heard from to be added"] : null,
    ["when full", a ? (a.overwrite_oldest ? "the oldest goes, never a favourite" : "no new ones")
      : r?.autoadd_unknown ? "no new ones: firmware without the setting" : "—",
      "What it does with a new node once its contacts are full"],
    ["now", roomSaid()],
  ].filter(Boolean);
}

// What it says of itself, as cards of rows: [label, value, help].
function partCards(part) {
  const me = radio?.self, dev = radio?.device, s = lastOf(health?.samples);
  const yes = (v) => (v ? "yes" : "no");
  const TELEMETRY = ["never", "to contacts allowed", "to anybody"];
  const telemetry = (v) => (v == null ? "—" : TELEMETRY[v] ?? String(v));
  if (part === "node") {
    if (!me) return [];
    return [
      { title: "who", id: "SELF_INFO", rows: [
        ["name", me.name], ["public key", el("code", { className: "clip", title: me.public_key }, me.public_key)],
        ["kind", KINDS[me.node_type] || me.node_type],
        ["position", hasPlace(me) ? `${me.lat.toFixed(5)}, ${me.lon.toFixed(5)}` : "none", "Where its adverts say it is"],
        ["position in adverts", me.advert_loc_policy ? "shared" : "not shared"],
      ] },
      { title: "lora", id: "SELF_INFO", rows: [
        ["frequency", `${me.frequency.toFixed(3)} MHz`], ["bandwidth", `${me.bandwidth} kHz`],
        ["spreading factor", `SF${me.spreading_factor}`], ["coding rate", `4/${me.coding_rate}`],
        ["tx power", `${me.tx_power} dBm`, `Of ${me.max_tx_power} dBm at most`], ["tx power, most", `${me.max_tx_power} dBm`],
      ] },
      { title: "behaviour", id: "SELF_INFO", rows: [
        ["extra acks", String(me.multi_acks), "Acks sent again for each message received"],
        ["telemetry: base", telemetry(me.telemetry_base)],
        ["telemetry: position", telemetry(me.telemetry_location)],
        ["telemetry: sensors", telemetry(me.telemetry_environment)],
      ] },
      { title: "new contacts", id: "AUTOADD_CONFIG", rows: newContactsRows(me) },
    ];
  }
  if (part === "device") {
    if (!dev) return [];
    return [
      { title: "device", id: "DEVICE_INFO", rows: [
        ["model", dev.model], ["firmware", dev.firmware], ["built", dev.build_date],
        ["protocol", String(dev.firmware_code), "The companion protocol version it speaks"],
        ["repeats", yes(dev.repeat), "Whether it passes on what it hears, as a repeater"],
        ["path hashes", `${dev.path_hash_mode + 1} byte${dev.path_hash_mode ? "s" : ""}`, "How long each hop of a path is"],
        ["bluetooth pin", dev.ble_pin_set ? "set" : "not set"],
      ] },
      { title: "room", id: "DEVICE_INFO", rows: [
        ["contacts", roomSaid()], ["channels", `${channels.length} of ${dev.max_channels}`],
        radio.battery ? ["storage", storage(radio.battery)] : null,
      ].filter(Boolean) },
    ];
  }
  if (!s) return [];
  const n = (v, unit = "") => (v == null ? "—" : `${v}${unit}`);
  return [
    { title: "core", id: "STATS", rows: [
      ["uptime", s.uptime == null ? "—" : duration(s.uptime)], ["battery", volts(s.millivolts)],
      ["storage", s.total_kb ? `${s.used_kb} of ${s.total_kb} KB` : "—"],
      ["send queue", n(s.queue, " packets")], ["error flags", s.errors ? `0x${s.errors.toString(16)}` : "none"],
    ] },
    { title: "radio", id: "STATS", rows: [
      ["noise floor", n(s.noise_floor, " dBm")], ["last heard", joined(s.last_snr != null && `${s.last_snr.toFixed(2)} dB snr`, s.last_rssi != null && `${s.last_rssi} dBm`) || "—"],
      ["sending", s.tx_air_secs == null ? "—" : duration(s.tx_air_secs), "Time on the air sending since it booted"],
      ["receiving", s.rx_air_secs == null ? "—" : duration(s.rx_air_secs), "Time on the air receiving since it booted"],
      ["busy now", s.air_rx == null ? "—" : `${s.air_rx.toFixed(1)} % receiving · ${s.air_tx.toFixed(2)} % sending`, "Since the sample before"],
    ] },
    { title: "packets", id: "STATS", rows: [
      ["received", n(s.recv)], ["of them", joined(`${n(s.recv_flood)} flood`, `${n(s.recv_direct)} direct`)],
      ["sent", n(s.sent)], ["of them ", joined(`${n(s.sent_flood)} flood`, `${n(s.sent_direct)} direct`)],
      ["bad", n(s.recv_errors), "Received with errors"],
    ] },
  ];
}

// The gist of each part, said on top of it.
const GISTS = {
  node: () => radio?.self && joined(KINDS[radio.self.node_type] || radio.self.node_type, lora(radio.self), `${radio.self.tx_power} dBm`,
    radio.self.manual_add_contacts && "contacts by hand", radio.contacts?.full && el("span", { className: "warn" }, "contacts full")),
  device: () => radio?.device && joined(radio.device.model, radio.device.firmware, `${contacts.size} of ${radio.device.max_contacts} contacts`,
    radio.device.repeat && el("span", { className: "warn" }, "repeats")),
  stats: () => {
    const s = lastOf(health?.samples);
    return s && joined(s.uptime != null && `up ${duration(s.uptime)}`, s.recv != null && `${s.recv} received`, s.sent != null && `${s.sent} sent`,
      `asked ${ago(Math.floor(s.at / 1000))}`);
  },
};
const PART_TITLES = { node: "node", device: "device", stats: "stats" };
const NOT_YET = { node: "it has not said who it is yet", device: "it has not said what it is yet",
  stats: "not asked yet: the splitter asks every two minutes, if the radio answers" };

function drawRadio() {
  if (!radio || current !== "radio") return;
  const me = radio.self, dev = radio.device;
  const [label, tone] = STATES[radio.state] || [radio.state, ""];
  const samples = health?.samples ?? [];
  const s = lastOf(samples);

  $("rd-who").replaceChildren(
    me ? avatar(me.public_key, me.name) : "",
    el("div", {}, el("div", { className: "name" }, me?.name || "not known yet"),
      el("div", { className: "dim" }, me ? `${shortKey(me.public_key)} · ${KINDS[me.node_type] || me.node_type}` : "")),
    me ? shareButton() : "");
  $("rd-node").replaceChildren(...kv([
    ["hardware", dev?.model || "—"],
    ["firmware", dev ? joined(dev.firmware, el("span", { className: "dim" }, dev.build_date)) : "—"],
    ["link", [el("span", { className: tone }, label), radio.up_since ? ` since ${hm(radio.up_since)}` : "",
      el("span", { className: "dim" }, ` · ${radio.backend}`),
      radio.losses ? el("span", { className: "warn" }, ` · ${radio.losses === 1 ? "lost once" : `lost ${radio.losses} times`}`) : ""]],
    ["clock", radioClock()],
    radio.state === "waiting" ? ["why", el("span", { className: "bad" }, radio.last_error || "—")] : null,
    radio.state === "waiting" && radio.next_attempt ? ["next try", inSecs(radio.next_attempt)] : null,
    ["lora", loraRow(me)],
    ["tx power", me ? `${me.tx_power} dBm` : "—"],
    ["contacts", roomSaid()],
    ["queue", radio.queue.in_flight ? joined(radio.queue.in_flight, `${radio.queue.waiting} waiting`) : radio.queue.waiting ? `${radio.queue.waiting} waiting` : "empty"],
  ]));

  // Power: the last said, and the battery's line.
  const mv = s?.millivolts ?? radio.battery?.millivolts;
  $("rd-power").replaceChildren(
    figure(volts(mv), "battery"),
    figure(radio.battery?.total_kb ? `${Math.round((radio.battery.used_kb / radio.battery.total_kb) * 100)} %` : "—", "storage used", storage(radio.battery)),
    figure(s?.uptime != null ? since(now() - s.uptime) : "—", "uptime"));
  const batteryPoints = samples.filter((x) => x.millivolts).map((x) => ({ at: x.at, v: x.millivolts / 1000 }));
  const batteryOpts = { ...CHARTS.battery, W: chartWidth("rd-battery") };
  $("rd-battery").replaceChildren(dayHas("battery")
    ? dayBars("battery", batteryPoints, batteryOpts)
    : batteryPoints.length
    ? hourBars(batteryPoints, batteryOpts)
    : el("p", { className: "faint" }, "not said yet: the splitter asks every two minutes"));

  // Air: how busy the channel is, what the radio sends, how loud it is.
  $("rd-air").replaceChildren(
    figure(s?.air_rx != null ? `${s.air_rx.toFixed(1)} %` : "—", "busy", "Of the time since the sample before, spent receiving"),
    figure(s?.air_tx != null ? `${s.air_tx.toFixed(2)} %` : "—", "sending", "Of the time since the sample before, spent sending"),
    figure(s?.noise_floor != null ? String(s.noise_floor) : "—", "noise, dBm", "The noise floor: how loud the channel is with nobody sending"));
  const utilPoints = samples.filter((x) => x.air_rx != null).map((x) => ({ at: x.at, v: x.air_rx }));
  const utilOpts = { ...CHARTS.util, W: chartWidth("rd-util") };
  $("rd-util").replaceChildren(dayHas("util")
    ? dayBars("util", utilPoints, utilOpts)
    : utilPoints.length
    ? hourBars(utilPoints, utilOpts)
    : el("p", { className: "faint" }, "not said yet: it takes two samples, two minutes apart"));

  $("rd-channels").replaceChildren(...channelLines());
  drawParts();
}

// What it says of itself: the part chosen, or what a search finds in them all.
function drawParts() {
  const find = $("radio-find").value.trim().toLowerCase();
  $("rd-tabs").replaceChildren(...PARTS.map((p) => {
    const b = el("button", { type: "button", onclick: () => choosePart(p) }, PART_TITLES[p]);
    b.setAttribute("aria-current", String(!find && p === radioPart));
    return b;
  }));
  const card = (c, part) => el("div", { className: "card" },
    el("h4", {}, part ? el("button", { type: "button", className: "open", title: `Open ${PART_TITLES[part]}`, onclick: () => choosePart(part) },
      `${PART_TITLES[part]} · ${c.title}`) : c.title, el("span", { className: "faint" }, ` ${c.id}`)),
    c.rows.map(([label, value, help]) => el("div", { className: "field" },
      el("span", { className: "label", title: help || "" }, label), el("span", { className: "value" }, value))));
  if (find) {
    const text = (v) => (v instanceof Node ? v.textContent : String(v));
    const found = PARTS.flatMap((p) => partCards(p).map((c) => {
      const whole = c.title.toLowerCase().includes(find);
      return { p, c: { ...c, rows: whole ? c.rows : c.rows.filter(([l, v]) => `${l} ${text(v)}`.toLowerCase().includes(find)) } };
    })).filter((x) => x.c.rows.length);
    $("rd-gist").replaceChildren(found.length ? `found in ${plural(found.length, "card")} · a title opens its part` : "nothing matches");
    $("rd-settings").replaceChildren(...stacks(found.map(({ c }) => c), found.map(({ p, c }) => card(c, p))));
    return;
  }
  const cards = partCards(radioPart);
  $("rd-gist").replaceChildren(...(GISTS[radioPart]() || [el("span", { className: "faint" }, NOT_YET[radioPart])]));
  $("rd-settings").replaceChildren(...stacks(cards, cards.map((c) => card(c))));
}

// The cards in two stacks, in order: the first ones on the left, as many as
// leave the two the least apart, by rows; on a tie the left takes more. Said
// by the rows, not the drawn heights, so a card never moves from one side to
// the other as the page draws again.
function stacks(cards, drawn) {
  if (!cards.length) return [];
  const rows = cards.map((c) => c.rows.length + 1);
  const all = rows.reduce((a, b) => a + b, 0);
  let left = 0, best = 0, gap = Infinity;
  for (let k = 1; k <= cards.length; k++) {
    left += rows[k - 1];
    const d = Math.abs(all - 2 * left);
    if (d <= gap) (gap = d), (best = k);
    else break;
  }
  return [el("div", { className: "stack" }, ...drawn.slice(0, best)), el("div", { className: "stack" }, ...drawn.slice(best))];
}

function choosePart(id) {
  radioPart = id;
  kept.set("radio-part", id);
  if ($("radio-find").value) $("radio-find").value = "";
  drawParts();
}

function stepPart(by) {
  choosePart(PARTS[(PARTS.indexOf(radioPart) + by + PARTS.length) % PARTS.length]);
}

$("radio-find").addEventListener("input", drawParts);

// --- Health: what the radio says of itself, when the splitter asks ---

let health = null;

async function loadHealth() {
  health = await api("/radio/health");
  await loadDay();
  drawRadio();
  drawStatus();
}
// --- Charts: plain SVG, one axis, the value said on hover ---

// Every chart is drawn at the width its box has, one SVG unit a pixel, so
// its labels are the same size wherever it is; a box not shown yet gets a
// guess, and the chart is drawn again when it is.
const chartWidth = (id) => Math.round($(id).clientWidth) || 300;

const SVG = "http://www.w3.org/2000/svg";
function svg(tag, attrs = {}, ...children) {
  const node = document.createElementNS(SVG, tag);
  for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
  for (const child of children) if (child) node.append(child);
  return node;
}
const tip = (text) => svg("title", {}, document.createTextNode(text));

// Stacked bars of heard and sent, one per bucket.
// One series only (single), the tip says just the count.
function columns(buckets, label, { W = 720, H = 140, every = 3, single = false } = {}) {
  const B = 18;
  const max = Math.max(1, ...buckets.map((b) => b.heard + b.sent));
  const w = W / buckets.length;
  const chart = svg("svg", { viewBox: `0 0 ${W} ${H + B}`, class: "columns", role: "img" },
    svg("line", { x1: 0, x2: W, y1: H, y2: H, class: "axis" }));
  buckets.forEach((b, i) => {
    const hh = (b.heard / max) * (H - 4), hs = (b.sent / max) * (H - 4);
    const x = i * w + 1, bw = Math.max(1, w - 2);
    const g = svg("g", {}, tip(single ? `${label(b)} · ${b.heard}` : `${label(b)} · ${b.heard} heard · ${b.sent} sent`));
    if (hh) g.append(svg("rect", { x, y: H - hh, width: bw, height: hh, rx: 2, class: "s1" }));
    if (hs) g.append(svg("rect", { x, y: H - hh - hs - (hh ? 2 : 0), width: bw, height: hs, rx: 2, class: "s2" }));
    g.append(svg("rect", { x: i * w, y: 0, width: w, height: H, class: "hit" }));
    chart.append(g);
    if (i % every === 0) {
      const t = svg("text", { x: i ? x + bw / 2 : 0, y: H + 13, class: "tick", "text-anchor": i ? "middle" : "start" });
      t.textContent = label(b);
      chart.append(t);
    }
  });
  return chart;
}

// One bar per hour of the last 24, the hour's average; hours with no
// sample are left empty.
// A fixed base and max keep a scale (battery: 3 to 4.3 V); low says the
// lowest, not the peak, for measures where going down is the news.
function hourBars(points, { unit = "", digits = 1, max: top, base = 0, low = false, W = 300, H = 48, every = 6 } = {}) {
  const B = 18, HOUR = 3_600_000;
  const end = Math.ceil(Date.now() / HOUR) * HOUR;
  const hours = Array.from({ length: 24 }, (_, i) => ({ start: end - (24 - i) * HOUR, sum: 0, n: 0 }));
  for (const p of points) {
    const i = Math.floor((p.at - (end - 24 * HOUR)) / HOUR);
    if (i >= 0 && i < 24) (hours[i].sum += p.v), hours[i].n++;
  }
  const max = top ?? Math.max(base + 1, ...hours.map((h) => (h.n ? h.sum / h.n : base)));
  const w = W / hours.length;
  const chart = svg("svg", { viewBox: `0 0 ${W} ${H + B}`, class: "columns", role: "img" },
    svg("line", { x1: 0, x2: W, y1: H, y2: H, class: "axis" }));
  const label = (h) => new Date(h.start).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", hourCycle: "h23" });
  hours.forEach((h, i) => {
    const x = i * w + 1, bw = Math.max(1, w - 2);
    const avg = h.n ? h.sum / h.n : null;
    const g = svg("g", {}, tip(`${label(h)} · ${avg == null ? "no sample" : `${avg.toFixed(digits)}${unit}, ${plural(h.n, "sample")}`}`));
    if (avg != null && avg > base) {
      const bh = barHeight(avg, base, max, H);
      g.append(svg("rect", { x, y: H - bh, width: bw, height: bh, rx: 1, class: "s1" }));
    }
    g.append(svg("rect", { x: i * w, y: 0, width: w, height: H, class: "hit" }));
    chart.append(g);
    if (i % every === 0) {
      const t = svg("text", { x: i ? x + bw / 2 : 0, y: H + 13, class: "tick", "text-anchor": i ? "middle" : "start" });
      t.textContent = label(h);
      chart.append(t);
    }
  });
  const last = points[points.length - 1];
  const values = points.map((p) => p.v);
  const edge = low ? `low ${Math.min(...values).toFixed(digits)}` : `peak ${Math.max(...values).toFixed(digits)}`;
  return el("div", {}, chart, el("p", { className: "dim chart-note" },
    `now ${last.v.toFixed(digits)}${unit} · ${edge}${unit}`));
}

// A bar's height: from the base up, at least a pixel, at most the chart.
const barHeight = (v, base, max, H) => Math.min(H - 4, Math.max(1, ((v - base) / (max - base)) * (H - 4)));

function legend() {
  return el("div", { className: "legend" },
    el("span", {}, el("i", { className: "s1" }), "heard"),
    el("span", {}, el("i", { className: "s2" }), "sent"));
}

// --- History: the figures the database keeps, an hour a row ---

const HOUR = 3600, DAY = 86_400;
// Seconds east of UTC, so days start at local midnight.
const tzOffset = () => -new Date().getTimezoneOffset() * 60;
// The starts of `count` steps of `step` seconds, the last the one now is in.
function stepStarts(step, count) {
  const off = tzOffset(), now = Math.floor(Date.now() / 1000);
  const end = Math.floor((now + off) / step) * step - off + step;
  return Array.from({ length: count }, (_, i) => end - (count - i) * step);
}
const readHistory = (since, step) => api(`/stats/history?since=${since}&step=${step}&offset=${tzOffset()}`);

// The last day, hour by hour, for the cards: read again a minute later at
// the soonest.
let day = null, dayRead = 0;
async function loadDay() {
  if (Date.now() - dayRead < 60_000) return;
  dayRead = Date.now();
  try {
    const starts = stepStarts(HOUR, 24);
    day = { starts, ...(await readHistory(starts[0], HOUR)) };
  } catch (e) {
    console.warn(e);
  }
}

// How a step is named: under its bar, and when hovered.
function stepNames(step, span) {
  const at = (t, o) => new Date(t * 1000).toLocaleString([], o);
  const HM = { hour: "2-digit", minute: "2-digit", hourCycle: "h23" };
  const tick = span <= DAY ? (t) => at(t, HM)
    : span <= 120 * DAY ? (t) => at(t, { day: "numeric", month: "short" })
    : (t) => at(t, { month: "short" });
  // Months say their year on the first label and in January.
  const label = span <= 120 * DAY ? (t) => tick(t)
    : (t, first) => (first || new Date(t * 1000).getMonth() === 0 ? at(t, { month: "short", year: "numeric" }) : tick(t));
  const date = (t) => at(t, { weekday: "short", day: "numeric", month: "short" });
  const tip = step < DAY ? (t) => `${date(t)} ${at(t, HM)}–${at(t + step, HM)}`
    : step === DAY ? date
    : (t) => `${at(t, { day: "numeric", month: "short" })} – ${at(Math.min(t + step - DAY, Date.now() / 1000), { day: "numeric", month: "short", year: "numeric" })}`;
  return { tick, label, tip };
}

// Bars, one per step: heard and sent stacked (traffic), or a measure's
// average. A step with no row is one the splitter was not running in: no
// bar, and the tip says so. Labels under the bars where the day (or the
// month) changes, at least `gap` pixels apart.
function stepChart(kind, starts, steps, step, { W = 720, H = 140, gap = 56, max: top, base = 0, unit = "", digits = 1, first = null } = {}) {
  const B = 18;
  const rows = new Map(steps.map((s) => [s.start, s]));
  const value = (s) => (kind === "traffic" ? s.heard + s.sent : s[kind]);
  const max = top ?? Math.max(kind === "traffic" ? 1 : base + 0.1, ...steps.map((s) => value(s) ?? base));
  const { tick, label, tip: when } = stepNames(step, starts.length * step);
  const w = W / starts.length;
  const chart = svg("svg", { viewBox: `0 0 ${W} ${H + B}`, class: "columns", role: "img" },
    svg("line", { x1: 0, x2: W, y1: H, y2: H, class: "axis" }));
  let lastTick = -Infinity;
  starts.forEach((start, i) => {
    const s = rows.get(start);
    const x = i * w + (w > 3 ? 1 : 0), bw = Math.max(1, w - (w > 3 ? 2 : 0));
    let said;
    const g = svg("g", {});
    if (!s) said = first != null && start + step <= first ? "before the first hour kept" : "the splitter was not running";
    else if (kind === "traffic") {
      said = `${s.heard} heard · ${s.sent} sent`;
      const hh = (s.heard / max) * (H - 4), hs = (s.sent / max) * (H - 4);
      if (hh) g.append(svg("rect", { x, y: H - hh, width: bw, height: hh, rx: w > 6 ? 2 : 0, class: "s1" }));
      if (hs) g.append(svg("rect", { x, y: H - hh - hs - (hh ? 2 : 0), width: bw, height: hs, rx: w > 6 ? 2 : 0, class: "s2" }));
    } else if (s[kind] == null) said = "no sample";
    else {
      const n = samplesOf(s, kind);
      said = `${s[kind].toFixed(digits)}${unit}, ${plural(n, "sample")}`;
      const bh = barHeight(s[kind], base, max, H);
      g.append(svg("rect", { x, y: H - bh, width: bw, height: bh, rx: w > 6 ? 1 : 0, class: "s1" }));
    }
    g.prepend(tip(`${when(start)} · ${said}`));
    g.append(svg("rect", { x: i * w, y: 0, width: w, height: H, class: "hit" }));
    chart.append(g);
    const cx = i * w + w / 2;
    if ((i === 0 || tick(start) !== tick(start - step)) && cx - lastTick >= gap && (i === 0 || cx <= W - gap / 3)) {
      const t = svg("text", { x: i ? cx : 0, y: H + 13, class: "tick", "text-anchor": i ? "middle" : "start" });
      t.textContent = label(start, i === 0);
      chart.append(t);
      lastTick = i ? cx : gap / 2;
    }
  });
  return chart;
}

// A measure over the last day, for a card: the kept hours, with what the
// radio said last (or what the hours say, after a restart).
function dayBars(kind, samples, { unit = "", digits = 1, max, base = 0, low = false, W }) {
  const values = samples.map((s) => s.v);
  const steps = day.steps.filter((s) => s[kind] != null);
  const kept = steps.map((s) => s[kind]);
  const pick = (v) => (low ? Math.min(...v) : Math.max(...v));
  const edge = `${low ? "low" : "peak"} ${pick([...values, ...kept]).toFixed(digits)}${unit}`;
  const now = values.length ? `now ${values[values.length - 1].toFixed(digits)}${unit}` : `last hour kept ${kept[kept.length - 1].toFixed(digits)}${unit}`;
  return el("div", {}, stepChart(kind, day.starts, day.steps, HOUR, { W, H: 48, max, base, unit, digits, gap: 64, first: day.first }),
    el("p", { className: "dim chart-note" }, `${now} · ${edge}`));
}
const dayHas = (kind) => day?.steps.some((s) => s[kind] != null);

// --- A chart opened: the same, bigger, over longer spans ---

const RANGES = [["24h", DAY], ["7d", 7 * DAY], ["30d", 30 * DAY], ["3m", 91 * DAY], ["1y", 365 * DAY], ["all", null]];
const STEPS = [HOUR, 3 * HOUR, 6 * HOUR, 12 * HOUR, DAY, 2 * DAY, 3 * DAY, 7 * DAY, 14 * DAY, 28 * DAY];
// Volts from an empty cell to a full one; the noise floor from as quiet as
// a radio hears to loud.
const CHARTS = {
  traffic: { title: "traffic" },
  battery: { title: "battery", unit: " V", digits: 2, base: 3, max: 4.3, low: true },
  util: { title: "channel busy", unit: " %", digits: 1 },
  air_tx: { title: "sending", unit: " %", digits: 2 },
  noise: { title: "noise floor", unit: " dBm", digits: 0, base: -130, max: -60 },
};
// How many samples went into a step's figure: the battery has its own; the
// rest come from the radio's stats, asked together.
const samplesOf = (s, kind) => (kind === "battery" ? s.battery_samples : s.util_samples);
const opened = { kind: null, range: "24h", first: null, rows: [] };
// A step's start as a spreadsheet takes it, in local time.
const stamp = (t) => {
  const d = new Date(t * 1000), two = (n) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${two(d.getMonth() + 1)}-${two(d.getDate())} ${two(d.getHours())}:${two(d.getMinutes())}`;
};

// The spans there is something kept for: a day always, and each longer
// one once the kept hours go back past the one before it.
function rangesKept(first) {
  const now = Date.now() / 1000;
  return RANGES.filter(([, span], i) => {
    if (i === 0) return true;
    if (first == null) return false;
    const before = RANGES[i - 1][1];
    return span == null ? first < now - RANGES[RANGES.length - 2][1] : first < now - before;
  });
}

async function openChart(kind) {
  opened.kind = kind;
  $("chart-title").textContent = CHARTS[kind].title;
  $("chart-legend").replaceChildren(kind === "traffic" ? legend() : "");
  if (!$("chart-dialog").open) $("chart-dialog").showModal();
  await drawChart();
}

async function drawChart() {
  const kind = opened.kind, spec = CHARTS[kind];
  const W = chartWidth("chart-plot");
  const now = Math.floor(Date.now() / 1000);
  const ranges = rangesKept(opened.first);
  if (!ranges.some(([k]) => k === opened.range)) opened.range = "24h";
  const span = RANGES.find(([k]) => k === opened.range)[1] ?? Math.max(DAY, now - (opened.first ?? now));
  const fit = Math.max(12, Math.floor(W / 7));
  const step = STEPS.find((s) => Math.ceil(span / s) <= fit) ?? STEPS[STEPS.length - 1];
  const starts = stepStarts(step, Math.ceil(span / step));
  let got;
  try {
    got = await readHistory(starts[0], step);
  } catch (e) {
    $("chart-plot").replaceChildren(el("p", { className: "bad" }, "could not read the kept figures"));
    return;
  }
  if (opened.kind !== kind) return;
  // The first hour kept may open longer spans: draw the pills again.
  const known = opened.first;
  opened.first = got.first;
  if (known !== got.first && rangesKept(got.first).length !== ranges.length) return drawChart();
  drawRanges(ranges);

  const steps = got.steps;
  const narrow = matchMedia("(max-width: 700px)").matches;
  $("chart-plot").replaceChildren(steps.length
    ? stepChart(kind, starts, steps, step, { W, H: narrow ? 120 : 180, max: spec.max, base: spec.base, unit: spec.unit, digits: spec.digits, first: got.first, gap: 64 })
    : el("p", { className: "faint" }, "nothing kept for this span yet"));

  // What it comes to, over the span.
  const { tip: when } = stepNames(step, starts.length * step);
  const have = new Set(steps.map((s) => s.start));
  const off = starts.filter((t) => got.first != null && t + step > got.first && !have.has(t)).length;
  const missing = off > 0 ? ` · ${off} ${step === HOUR ? "hour" : "step"}${off === 1 ? "" : "s"} with the splitter not running` : "";
  let note, head, cells, raw, rawHead;
  if (kind === "traffic") {
    const heard = steps.reduce((n, s) => n + s.heard, 0), sent = steps.reduce((n, s) => n + s.sent, 0);
    note = `${heard.toLocaleString()} heard · ${sent.toLocaleString()} sent`;
    head = ["when", "heard", "sent"];
    cells = (s) => [when(s.start), s.heard.toLocaleString(), s.sent.toLocaleString()];
    rawHead = ["start", "heard", "sent"];
    raw = (s) => [s.heard, s.sent];
  } else {
    const said = steps.filter((s) => s[kind] != null);
    const n = said.reduce((a, s) => a + samplesOf(s, kind), 0);
    const avg = n ? said.reduce((a, s) => a + s[kind] * samplesOf(s, kind), 0) / n : null;
    const values = said.map((s) => s[kind]);
    const edge = spec.low ? `low ${Math.min(...values).toFixed(spec.digits)}` : `peak ${Math.max(...values).toFixed(spec.digits)}`;
    note = avg == null ? "no sample in this span" : `average ${avg.toFixed(spec.digits)}${spec.unit} · ${edge}${spec.unit} · ${plural(n, "sample")}`;
    head = ["when", "average", "samples"];
    cells = (s) => [when(s.start), s[kind] == null ? "—" : `${s[kind].toFixed(spec.digits)}${spec.unit}`, String(samplesOf(s, kind))];
    rawHead = ["start", `${kind}${spec.unit.trim() ? ` ${spec.unit.trim()}` : ""}`, "samples"];
    raw = (s) => [s[kind] == null ? "" : s[kind].toFixed(2), samplesOf(s, kind)];
  }
  const each = step === HOUR ? "an hour" : step < DAY ? `${step / HOUR} hours` : step === DAY ? "a day" : `${step / DAY} days`;
  $("chart-note").textContent = `${note} · a bar is ${each}${missing}`;
  opened.rows = [rawHead, ...steps.map((s) => [stamp(s.start), ...raw(s)])];
  $("chart-table").replaceChildren(el("table", {},
    el("thead", {}, el("tr", {}, ...head.map((h, i) => el("th", { className: i ? "n" : "" }, h)))),
    el("tbody", {}, ...steps.slice().reverse().map((s) =>
      el("tr", {}, ...cells(s).map((c, i) => el("td", { className: i ? "n" : "" }, c)))))));
}

function drawRanges(ranges) {
  const box = $("chart-ranges");
  const at = Math.max(0, ranges.findIndex(([k]) => k === opened.range));
  box.style.setProperty("--n", ranges.length);
  box.style.setProperty("--at", at);
  // Built again only when the spans change, so the keys stay on them.
  const keys = ranges.map(([k]) => k).join();
  if (box.dataset.keys !== keys) {
    box.dataset.keys = keys;
    box.replaceChildren(el("span", { className: "thumb", "aria-hidden": "true" }), ...ranges.map(([k]) => {
      const input = el("input", { type: "radio", name: "chart-range", value: k });
      input.addEventListener("change", () => {
        opened.range = k;
        drawChart();
      });
      return el("label", {}, input, k);
    }));
  }
  for (const input of box.querySelectorAll("input")) input.checked = input.value === opened.range;
}

$("chart-close").addEventListener("click", () => $("chart-dialog").close());
$("chart-table-toggle").addEventListener("click", () => {
  const open = $("chart-table").hidden;
  $("chart-table").hidden = !open;
  $("chart-table-toggle").setAttribute("aria-expanded", String(open));
});
// What is shown, tab separated, oldest first: pasted, a spreadsheet makes
// columns of it. Away from https or localhost the browser keeps the
// clipboard: the table is shown and selected instead, to copy by hand.
$("chart-copy").addEventListener("click", async () => {
  const button = $("chart-copy");
  const tsv = opened.rows.map((r) => r.join("\t")).join("\n");
  let done = "copied";
  try {
    await navigator.clipboard.writeText(`${tsv}\n`);
  } catch {
    if ($("chart-table").hidden) $("chart-table-toggle").click();
    getSelection().selectAllChildren($("chart-table"));
    done = "selected: copy it with ctrl+c";
  }
  button.classList.add("done");
  button.title = done;
  setTimeout(() => (button.classList.remove("done"), (button.title = "Copy what is shown, to paste in a spreadsheet")), 2000);
});
$("chart-dialog").addEventListener("click", (e) => e.target === $("chart-dialog") && $("chart-dialog").close());
$("chart-dialog").addEventListener("close", () => (opened.kind = null));
for (const box of document.querySelectorAll("[data-chart]")) {
  const kind = box.dataset.chart;
  box.tabIndex = 0;
  box.setAttribute("role", "button");
  box.setAttribute("aria-label", `${CHARTS[kind].title}: open it over longer spans`);
  box.title = "Open it over longer spans";
  box.addEventListener("click", () => openChart(kind));
  box.addEventListener("keydown", (e) => {
    if (e.key === "Enter" || e.key === " ") {
      e.preventDefault();
      openChart(kind);
    }
  });
}

// Horizontal bars: a label, heard and sent stacked, the total; or what
// each row says of itself, as its title.
function barList(rows) {
  const max = Math.max(1, ...rows.map((r) => r.heard + r.sent));
  return el("div", { className: "bars" }, ...rows.map((r) => el("div", { className: "row", title: r.title ?? `${r.heard} heard · ${r.sent} sent` },
    el("span", { className: "label" }, r.label),
    el("span", { className: "track" },
      el("i", { className: "s1", style: `width: ${(r.heard / max) * 100}%` }),
      el("i", { className: "s2", style: `width: ${(r.sent / max) * 100}%` })),
    el("span", { className: "n" }, String(r.heard + r.sent)))));
}

// --- Contacts ---

let contactList = [];
let sort = { key: "advert", dir: -1 };

const SORTS = {
  name: (c) => c.name.toLowerCase(),
  key: (c) => c.public_key,
  kind: (c) => c.node_type,
  hops: (c) => c.hops ?? 99,
  advert: (c) => c.last_advert ?? 0,
};

async function loadContacts() {
  contactList = await api("/contacts");
  contacts.clear();
  for (const c of contactList) contacts.set(c.public_key, c);
  drawContacts();
  drawRadio();
  drawStatus();
  if (current === "chat") drawChats();
}

// The contacts: the list on one side, the one chosen on the other, at a
// glance; all of it, in the contact's dialog. On a narrow screen there is
// no other side: a contact chosen opens its dialog.
let chosen = null;
let shownContacts = [];
const wide = () => matchMedia("(min-width: 1000px)").matches;

const star = (c) => (c?.favourite ? el("span", { className: "star", title: "A favourite in the radio" }, "★ ") : "");
const pathSaid = (c) => (c.path.length ? c.path.join(" → ") : "");

function drawContacts() {
  const filter = $("contacts-filter").value.trim().toLowerCase();
  const kind = $("contacts-kind").value;
  const heard = Number($("contacts-heard").value) || 0;
  const shown = contactList
    .filter((c) => !filter || c.name.toLowerCase().includes(filter) || c.public_key.startsWith(filter))
    .filter((c) => !kind || c.node_type === kind)
    .filter((c) => !heard || (c.last_advert && now() - c.last_advert <= heard));
  // Favourites first, whatever the order.
  const by = SORTS[sort.key];
  shown.sort((a, b) => {
    if (a.favourite !== b.favourite) return a.favourite ? -1 : 1;
    const [x, y] = [by(a), by(b)];
    return (x < y ? -1 : x > y ? 1 : 0) * sort.dir;
  });
  shownContacts = shown;
  const all = contactList.length;
  $("ct-count-list").textContent = shown.length === all ? String(all) : `${shown.length}/${all}`;
  if (wide() && (chosen == null || !contacts.has(chosen)) && shown.length) chosen = shown[0].public_key;
  $("contacts-rows").replaceChildren(...(shown.length ? shown.map((c) => {
    const row = el("tr", { className: c.public_key === chosen ? "chosen" : "", onclick: () => chooseContact(c.public_key, true) },
      el("td", { className: "av" }, avatar(c.public_key, c.name)),
      el("td", { className: "name" }, star(c), c.name || el("span", { className: "faint" }, "unnamed")),
      el("td", { className: "dim wide" }, c.public_key.slice(0, 12)),
      el("td", { className: "dim mid" }, KINDS[c.node_type] || c.node_type),
      el("td", { className: "num", title: pathSaid(c) }, hopsSaid(c.hops)),
      el("td", { className: "num dim", title: c.last_advert ? new Date(c.last_advert * 1000).toLocaleString() : "" },
        c.last_advert ? ago(c.last_advert).replace(" ago", "") : "never"));
    row.dataset.key = c.public_key;
    return row;
  }) : [el("tr", {}, el("td", { colSpan: 6, className: "empty" }, filter || kind || heard ? "no contact matches" : "no contacts"))]));
  if (wide()) drawDetail();
}

// A contact chosen: on a desk it shows on the other side; on a narrow
// screen its dialog opens.
function chooseContact(key, clicked = false) {
  if (!wide()) return clicked && showContact(key);
  chosen = key;
  for (const tr of $("contacts-rows").children) tr.classList.toggle("chosen", tr.dataset.key === key);
  $("contacts-rows").querySelector("tr.chosen")?.scrollIntoView({ block: "nearest" });
  drawDetail();
}

function stepContact(by) {
  if (!shownContacts.length) return;
  const at = shownContacts.findIndex((c) => c.public_key === chosen);
  const next = shownContacts[Math.max(0, Math.min(shownContacts.length - 1, at < 0 ? 0 : at + by))];
  if (wide()) chooseContact(next.public_key);
  else chosen = next.public_key, showContact(next.public_key);
}

// What there is to say of a contact, a line each.
function contactFacts(c) {
  const kept = messages.filter((m) => m.kind === "contact" && m.from_key && c.public_key.startsWith(m.from_key)).length;
  return [
    ["kind", KINDS[c.node_type] || c.node_type],
    ["key", el("code", { className: "clip", title: c.public_key }, c.public_key)],
    ["path", joined(hopsSaid(c.hops), c.path.length && el("span", { className: "dim", title: "Each hop, as the first bytes of a repeater's key" }, pathSaid(c)))],
    ["advert", c.last_advert ? el("span", { title: "By its own clock" }, `${ago(c.last_advert)} · ${clock(c.last_advert)}`) : el("span", { className: "faint" }, "never")],
    c.lat || c.lon ? ["position", `${c.lat.toFixed(5)}, ${c.lon.toFixed(5)}`] : null,
    ["listed", c.seen_at ? `${ago(c.seen_at)}, as the radio said it last` : "—"],
    ["messages", kept ? `${kept}${messages.length >= CHAT_LIMIT ? "+" : ""} kept` : el("span", { className: "faint" }, "none kept")],
  ].filter(Boolean);
}

function drawDetail() {
  const c = chosen != null ? contacts.get(chosen) : null;
  if (!c) {
    $("ct-detail").replaceChildren(el("p", { className: "faint" }, shownContacts.length ? "choose a contact" : ""));
    return;
  }
  $("ct-detail").replaceChildren(
    el("div", { className: "identity" },
      avatar(c.public_key, c.name),
      el("div", {}, el("div", { className: "name" }, star(c), c.name || "unnamed"),
        el("div", { className: "dim" }, `${shortKey(c.public_key)} · ${KINDS[c.node_type] || c.node_type}`)),
      shareButton(c.public_key)),
    el("dl", { className: "kv" }, ...kv(contactFacts(c))),
    contactDoings(c.public_key, true));
}

// A contact, opened: on a narrow screen, or with enter.
let openKey = null;
function showContact(key) {
  const c = contacts.get(key);
  if (!c) return;
  openKey = key;
  $("node-head-avatar").replaceChildren(avatar(key, c.name));
  $("node-title").replaceChildren(star(c), c.name || shortKey(key));
  $("node-head-id").textContent = shortKey(key);
  $("node-body").replaceChildren(contactDoings(key, false), shareLine(key),
    el("dl", { className: "kv" }, ...kv(contactFacts(c))));
  if (!$("node-dialog").open) $("node-dialog").showModal();
}

$("node-close").addEventListener("click", () => $("node-dialog").close());
$("node-dialog").addEventListener("close", () => (openKey = null));
$("node-dialog").addEventListener("click", (e) => {
  if (e.target === $("node-dialog")) $("node-dialog").close();
});
// Any contact shown in the sections opens on a click, but those in the
// conversations' list, where a click opens the conversation.
document.addEventListener("click", (e) => {
  const target = e.target.closest("[data-node]");
  if (!target || target.closest(".chat-item, header, dialog, #contacts-rows, #ct-detail .identity")) return;
  if (contacts.has(target.dataset.node)) showContact(target.dataset.node);
});

// What can be done with a contact: in its side, with the keys; in its
// dialog, which a narrow screen has instead, without.
function contactDoings(key, keys) {
  const c = contacts.get(key);
  const chat = messages.some((m) => chatOf(m).id === chatIdOf(key));
  const close = () => $("node-dialog").open && $("node-dialog").close();
  const button = (k, label, onclick, title, danger) => el("button", { type: "button", className: danger ? "danger" : "", title, onclick },
    keys && k ? el("kbd", {}, k) : "", label);
  return el("div", { className: "doings" },
    keys ? button("↵", "all", () => showContact(key), "All the splitter knows of it (enter)") : "",
    chat ? button("c", "chat", () => (close(), chatWith(key)), "Its messages") : "",
    c?.hops != null ? button("", "reset path", () => resetPath(key), "Forget the path to it: the next message floods and finds it again. Nothing goes on the air now.") : "",
    button("del", "forget…", () => forgetContact(key), "Forget it: from the radio, its messages, or both", true));
}

function resetPath(key) {
  const name = contacts.get(key)?.name || shortKey(key);
  return act("POST", `/contacts/${key}/reset-path`, `the path to ${name} is forgotten; the next message floods`);
}

function chatWith(key) {
  openChat = chatIdOf(key);
  show("chat");
  refreshShown();
  drawChats();
}

// Forget a contact: from the radio, its messages kept here, or both, as
// chosen.
let forgetting = null;
function forgetContact(key) {
  forgetting = key;
  const name = contacts.get(key)?.name || shortKey(key);
  const kept = messages.filter((m) => m.kind === "contact" && m.from_key && key.startsWith(m.from_key)).length;
  $("forget-title").textContent = `forget ${name}`;
  $("forget-radio").checked = contacts.has(key);
  $("forget-radio").disabled = !contacts.has(key);
  $("forget-messages").checked = false;
  $("forget-messages").disabled = !kept;
  $("forget-count").textContent = kept ? `(${kept}${messages.length >= CHAT_LIMIT ? "+" : ""})` : "(none)";
  $("forget-go").disabled = !$("forget-radio").checked;
  if ($("node-dialog").open) $("node-dialog").close();
  $("forget-dialog").showModal();
}
for (const id of ["forget-radio", "forget-messages"]) {
  $(id).addEventListener("change", () => ($("forget-go").disabled = !$("forget-radio").checked && !$("forget-messages").checked));
}
$("forget-close").addEventListener("click", () => $("forget-dialog").close());
$("forget-cancel").addEventListener("click", () => $("forget-dialog").close());
$("forget-dialog").addEventListener("click", (e) => e.target === $("forget-dialog") && $("forget-dialog").close());
$("forget-go").addEventListener("click", async () => {
  const key = forgetting;
  const name = contacts.get(key)?.name || shortKey(key);
  const [radioToo, messagesToo] = [$("forget-radio").checked, $("forget-messages").checked];
  $("forget-dialog").close();
  if (messagesToo && await act("DELETE", `/messages?contact=${key}`, (r) => `${r.deleted} of ${name}'s messages deleted`)) reloadMessages();
  if (radioToo) await act("DELETE", `/contacts/${key}`, `${name} removed from the radio`);
});

// The order the o key goes through.
const ORDERS = ["advert", "name", "hops", "kind"];
function orderBy(key) {
  sort = { key, dir: sort.key === key ? -sort.dir : key === "advert" ? -1 : 1 };
  for (const other of document.querySelectorAll("#contacts-head [data-sort]")) other.removeAttribute("aria-sort");
  document.querySelector(`#contacts-head [data-sort="${key}"]`).setAttribute("aria-sort", sort.dir > 0 ? "ascending" : "descending");
  drawContacts();
}

$("contacts-filter").addEventListener("input", drawContacts);
// Enter in the box: to the first found, and the keys are the list's again.
$("contacts-filter").addEventListener("keydown", (e) => {
  if (e.key !== "Enter") return;
  e.preventDefault();
  $("contacts-filter").blur();
  if (shownContacts.length) chooseContact(shownContacts[0].public_key, true);
});
for (const id of ["contacts-kind", "contacts-heard"]) {
  $(id).value = kept.get(id) ?? "";
  // Chosen, the keys are the section's again.
  $(id).addEventListener("change", () => (kept.set(id, $(id).value), $(id).blur(), drawContacts()));
}
for (const th of document.querySelectorAll("#contacts-head [data-sort]")) th.addEventListener("click", () => orderBy(th.dataset.sort));

// --- Chat: what is kept, as conversations, to read ---

const CHAT_LIMIT = 500;
let messages = [];
let openChat = null;
const timeOf = (at) => new Date(at * 1000).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23" });

function dayOf(at) {
  const when = new Date(at * 1000);
  const today = new Date();
  const start = (d) => new Date(d.getFullYear(), d.getMonth(), d.getDate()).getTime();
  const days = Math.round((start(today) - start(when)) / 86_400_000);
  if (days === 0) return "today";
  if (days === 1) return "yesterday";
  return when.toLocaleDateString([], { weekday: "long", day: "numeric", month: "long",
    year: when.getFullYear() === today.getFullYear() ? undefined : "numeric" });
}

// A message's conversation: its channel, or the contact that sent it. A
// message names its sender by the first bytes of its key.
const chatIdOf = (key) => `ct${key.slice(0, 12)}`;
// A direct message an app sent is the conversation with whom it went to.
function chatOf(m) {
  if (m.kind === "channel") return { id: `ch${m.channel}`, kind: "channel", channel: m.channel };
  const other = m.to_key ?? m.from_key;
  const c = byPrefix(other);
  return { id: c ? chatIdOf(c.public_key) : `ct${other ?? "?"}`, kind: "contact", key: c?.public_key ?? null, prefix: other };
}
// Whether the radio itself said it: a message an app sent through it.
const saidByRadio = (m) => m.to_key != null || (m.from_key != null && radio?.self?.public_key.startsWith(m.from_key));

function chatTitle(chat) {
  if (chat.kind === "channel") return channelOf(chat.channel) ? channelTitle(channelOf(chat.channel)) : `channel ${chat.channel}`;
  return chat.key ? contacts.get(chat.key)?.name || shortKey(chat.key) : chat.prefix || "unknown";
}

async function loadMessages() {
  messages = await api(`/messages?limit=${CHAT_LIMIT}`);
  drawChats();
  if (current === "contacts" && wide()) drawDetail();
}

// The conversations shown, in order, as j and k go through them.
let chatShown = [];

function drawChats() {
  const chats = new Map();
  // Every channel of the radio's, said in or not.
  for (const c of channels) chats.set(`ch${c.index}`, { id: `ch${c.index}`, kind: "channel", channel: c.index, messages: [] });
  for (const m of messages) {
    const chat = chatOf(m);
    if (!chats.has(chat.id)) chats.set(chat.id, { ...chat, messages: [] });
    chats.get(chat.id).messages.push(m);
  }
  // Channels first, by index; then contacts, the most recent first.
  const list = [...chats.values()].sort((a, b) =>
    a.kind !== b.kind ? (a.kind === "channel" ? -1 : 1)
      : a.kind === "channel" ? a.channel - b.channel : b.messages[0].received_at - a.messages[0].received_at);
  const wanted = $("chat-find").value.trim().toLowerCase();
  chatShown = wanted
    ? list.filter((chat) => chatTitle(chat).toLowerCase().includes(wanted) || (chat.kind === "channel" && String(chat.channel) === wanted)
      || (chat.kind === "contact" && (chat.key ?? chat.prefix ?? "").startsWith(wanted)))
    : list;
  // At first, the one said in last.
  if (!openChat || !chats.has(openChat)) {
    const said = list.filter((c) => c.messages.length).sort((a, b) => b.messages[0].received_at - a.messages[0].received_at);
    openChat = (said[0] ?? list[0])?.id ?? null;
  }
  $("chat-items").replaceChildren(...(chatShown.length ? chatShown.map((chat) => {
    const last = chat.messages[0];
    const item = el("button", { type: "button", className: `chat-item${chat.id === openChat ? " open" : ""}${last ? "" : " empty-chat"}`, "data-chat": chat.id },
      el("span", { className: "t" },
        chat.kind === "contact" ? avatar(chat.key ?? chat.prefix, chatTitle(chat))
          : el("span", { className: "n" }, String(chat.channel)),
        el("b", {}, chatTitle(chat)), last ? el("small", {}, ago(last.received_at)) : ""),
      el("span", { className: "last" }, last ? `${speaker(last)}: ${lastSaid(last)}` : "nothing kept yet"));
    item.addEventListener("click", () => openChatId(chat.id));
    return item;
  }) : [el("p", { className: "empty" }, list.length ? "none by that name" : "nothing kept")]));
  drawChat(chats.get(openChat));
}

function openChatId(id) {
  openChat = id;
  drawChats();
  document.querySelector(`#chat-items [data-chat="${id}"]`)?.scrollIntoView({ block: "nearest" });
}

// The one before or after among those shown.
function stepChat(by) {
  if (!chatShown.length) return;
  const at = chatShown.findIndex((c) => c.id === openChat);
  const next = at < 0 ? 0 : Math.max(0, Math.min(chatShown.length - 1, at + by));
  openChatId(chatShown[next].id);
}

$("chat-find").addEventListener("input", drawChats);
// Down or Enter from the box opens the first one found, and leaves it.
$("chat-find").addEventListener("keydown", (e) => {
  if ((e.key === "ArrowDown" || e.key === "Enter") && chatShown.length) {
    e.preventDefault();
    openChatId(chatShown[0].id);
    e.target.blur();
  }
});

// A message in a line, for the list: a reaction as such.
function lastSaid(m) {
  const r = m.text.match(REACTION);
  return r ? `reacted ${r[2]}` : shown(m.text.replace(MENTION, (_, who) => `@${who} `));
}

// Who said it: on a channel, the name the text starts with; from a
// contact, its name.
function speaker(m) {
  if (m.kind === "channel") return m.sender || "?";
  if (saidByRadio(m)) return radio?.self?.name || "this radio";
  const c = byPrefix(m.from_key);
  return c?.name || m.from_key || "?";
}
// Their key, if known: for the colour, and to open them.
function speakerKey(m) {
  if (m.kind === "contact") return saidByRadio(m) ? radio?.self?.public_key ?? null : byPrefix(m.from_key)?.public_key ?? null;
  if (m.sent_by_port != null && radio?.self) return radio.self.public_key;
  return contactList.find((c) => c.name === m.sender)?.public_key ?? null;
}

// SHA-256, for the hash a reaction names its message by: crypto.subtle is
// there only over https or on localhost.
function sha256(bytes) {
  const K = [0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2];
  const h = [0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19];
  const n = Math.ceil((bytes.length + 9) / 64) * 64;
  const m = new Uint8Array(n);
  m.set(bytes);
  m[bytes.length] = 0x80;
  new DataView(m.buffer).setUint32(n - 4, bytes.length * 8);
  const w = new Uint32Array(64), rot = (x, k) => (x >>> k) | (x << (32 - k));
  for (let at = 0; at < n; at += 64) {
    for (let i = 0; i < 16; i++) w[i] = new DataView(m.buffer).getUint32(at + i * 4);
    for (let i = 16; i < 64; i++) {
      const s0 = rot(w[i - 15], 7) ^ rot(w[i - 15], 18) ^ (w[i - 15] >>> 3);
      const s1 = rot(w[i - 2], 17) ^ rot(w[i - 2], 19) ^ (w[i - 2] >>> 10);
      w[i] = (w[i - 16] + s0 + w[i - 7] + s1) | 0;
    }
    let [a, b, c, d, e, f, g, k] = h;
    for (let i = 0; i < 64; i++) {
      const t1 = (k + (rot(e, 6) ^ rot(e, 11) ^ rot(e, 25)) + ((e & f) ^ (~e & g)) + K[i] + w[i]) | 0;
      const t2 = ((rot(a, 2) ^ rot(a, 13) ^ rot(a, 22)) + ((a & b) ^ (a & c) ^ (b & c))) | 0;
      [k, g, f, e, d, c, b, a] = [g, f, e, (d + t1) | 0, c, b, a, (t1 + t2) | 0];
    }
    [a, b, c, d, e, f, g, k].forEach((v, i) => (h[i] = (h[i] + v) | 0));
  }
  return h.flatMap((v) => [v >>> 24, (v >>> 16) & 0xff, (v >>> 8) & 0xff, v & 0xff]);
}

// How MeshCore's apps name a message a reaction is to: the start of the
// SHA-256 of its text and the time it was sent, in their base 32.
const hashes = new Map();
function messageHash(m) {
  if (hashes.has(m.id)) return hashes.get(m.id);
  const text = new TextEncoder().encode(m.text.replace(/^[ \t]+|[ \t]+$/g, ""));
  const all = new Uint8Array(text.length + 4);
  all.set(text);
  new DataView(all.buffer).setUint32(text.length, m.sent_at >>> 0, true);
  const bits = sha256(all).slice(0, 5).reduce((acc, b) => acc * 256 + b, 0);
  const B32 = "0123456789abcdefghjkmnpqrstvwxyz";
  const hash = Array.from({ length: 8 }, (_, i) => B32[Math.floor(bits / 2 ** ((7 - i) * 5)) % 32]).join("");
  hashes.set(m.id, hash);
  return hash;
}

// A reaction as the apps write it: whom to, on a channel, the emoji, and
// on a line of its own the hash of the message it is to.
const REACTION = /^(?:@\[([^\]]+)\])?([\p{Extended_Pictographic}\p{Emoji_Modifier}\u200d\ufe0f]{1,16})\n([0-9a-z]{8})$/u;
// A reply: the one answered, named first.
const MENTION = /^@\[([^\]]+)\]\s*/;

function drawChat(chat) {
  if (!chat) {
    $("chat-head").replaceChildren();
    $("chat-lines").replaceChildren(el("p", { className: "empty" }, "no messages kept"));
    return;
  }
  const sub = chat.kind === "channel" ? `channel ${chat.channel}` : `from ${chat.key ? shortKey(chat.key) : chat.prefix}`;
  if (!chat.messages.length) {
    $("chat-head").replaceChildren(el("h3", {}, chatTitle(chat)), el("small", {}, `${sub} · nothing kept`));
    $("chat-lines").replaceChildren(el("p", { className: "empty" }, `nothing said in ${chatTitle(chat)} since the splitter keeps it`));
    $("chat-lines").dataset.chat = chat.id;
    return;
  }
  $("chat-head").replaceChildren(el("h3", {}, chatTitle(chat)), el("small", {}, `${sub} · ${chat.messages.length} kept`));
  const lines = [];
  let day = null;
  // What a reaction is to, among the messages kept; a reply, its mention.
  const said = (m) => {
    const r = m.text.match(REACTION);
    if (r) {
      const to = chat.messages.find((x) => x !== m && messageHash(x) === r[3]);
      const quote = to ? shown(to.text.length > 60 ? `${to.text.slice(0, 60)}…` : to.text) : null;
      const whose = to ? speaker(to) : r[1];
      return el("span", { className: "reacts" }, `reacts ${r[2]} to `,
        quote ? `${whose}'s “${quote}”` : whose ? `a message of ${whose}'s no longer kept` : "a message no longer kept");
    }
    const mention = m.text.match(MENTION);
    if (mention) return [el("b", { className: "mention" }, `@${mention[1]}`), " ", shown(m.text.slice(mention[0].length))];
    return shown(m.text);
  };
  for (const m of [...chat.messages].reverse()) {
    const d = dayOf(m.received_at);
    if (d !== day) lines.push(el("div", { className: "day", role: "separator" }, (day = d)));
    const name = speaker(m), key = speakerKey(m);
    const nick = el("span", { className: "nick tinted", style: nodeStyle(key || name), title: key ? `${name} ${shortKey(key)}` : name }, name);
    if (key && contacts.has(key)) nick.dataset.node = key;
    const late = m.sent_at && Math.abs(m.received_at - m.sent_at) > 120
      ? el("span", { className: "q", title: `Sent at ${new Date(m.sent_at * 1000).toLocaleString()}, by the sender's clock` }, "  · sent earlier") : "";
    lines.push(el("div", { className: "line" },
      el("time", { title: new Date(m.received_at * 1000).toLocaleString() }, timeOf(m.received_at)),
      nick,
      el("span", { className: "bar-v" }, "│"),
      el("span", { className: "text" }, said(m), late,
        m.sent_by_port != null ? el("span", { className: "q" }, `  · sent by ${m.sent_by_app || "an app"} on ${m.sent_by_port}`) : "")));
  }
  const pane = $("chat-lines");
  if (pane.dataset.chat !== chat.id) chatAtEnd = true;
  pane.replaceChildren(...lines);
  if (chatAtEnd) pane.scrollTop = pane.scrollHeight;
  pane.dataset.chat = chat.id;
}
$("chat-lines").addEventListener("scroll", () => {
  const pane = $("chat-lines");
  if (pane.clientHeight) chatAtEnd = pane.scrollHeight - pane.scrollTop - pane.clientHeight < 40;
});

// --- Traffic: the frame log ---

const LOG_SHOWN = 500;
let frames = [];
// The codes seen, by name, so the box can take a name.
const codes = new Map();

const party = (who) => {
  if (!who) return "";
  if (who.kind === "app") return `${who.app || "app"} ${who.port}`;
  return { splitter: "splitter", panel: "panel", everybody: "every app", nobody: "nobody" }[who.kind] ?? who.kind;
};
// Who it is of: who sent it to the radio, or where the radio's went; a
// packet heard came from the mesh.
const whoOf = (f) => (f.heard ? "mesh" : f.direction === "to_radio" ? party(f.origin) : party(f.delivery));
const kindOf = (f) => (f.heard ? "mesh" : (f.direction === "to_radio" ? f.origin : f.delivery)?.kind ?? "");
const arrow = (f) => (f.direction === "to_radio"
  ? el("span", { className: "dir to", title: "to the radio" }, "→")
  : el("span", { className: "dir from", title: "from the radio" }, "←"));

// What became of a command.
function outcome(f) {
  const o = f.outcome;
  if (!o) return "";
  if (o.kind === "ok") return el("span", { className: "ok", title: "The radio did it" }, "✓");
  if (o.kind === "sent") return el("span", { className: "ok", title: "The radio took it to send" }, "✓ sent");
  if (o.kind === "cached") return el("span", { className: "dim", title: "The splitter answered it from its cache" }, "cache");
  if (o.kind === "error") return el("span", { className: "bad", title: "The radio refused it" }, `✗ err ${o.code}`);
  return el("span", { className: "bad" }, `✗ ${o.kind}`);
}

// What a frame says: its fields in a line, or the packet heard.
function whatOf(f) {
  if (f.heard) return joined(f.heard.payload_type, f.heard.route.replace(/_/g, " "), `${f.heard.size} B`);
  return f.summary;
}

function frameRow(f, fresh) {
  const time = new Date(f.at);
  const chosenRow = current === "traffic" && f.seq === chosenSeq;
  const h = f.heard;
  return el("tr", { className: `${kindOf(f)}${fresh ? " fresh" : ""}${chosenRow ? " chosen" : ""}`, title: "click to open it", "data-seq": f.seq },
    el("td", { className: "dim", title: time.toLocaleString() }, timeOf(f.at / 1000)),
    el("td", {}, arrow(f)),
    el("td", { className: kindOf(f) === "nobody" ? "faint" : "" }, whoOf(f)),
    el("td", { className: "port", title: `0x${f.code.toString(16).padStart(2, "0")}` }, f.name),
    el("td", { className: "what" }, whatOf(f)),
    el("td", { className: "num" }, h ? h.snr.toFixed(1) : ""),
    el("td", { className: "num" }, h ? String(h.rssi) : ""),
    el("td", { className: "num", title: h?.path.join(" → ") || "" }, h ? String(h.hops) : ""),
    el("td", {}, outcome(f)));
}

// A frame where the table does not fit: when, which, what became of it
// and who on a line, who always at the end, whether there is an outcome or
// not; what it says, if anything, under it.
function frameLine(f, fresh) {
  const h = f.heard;
  const what = whatOf(f);
  const done = outcome(f);
  return el("div", { className: `heard-row log-row ${kindOf(f)}${fresh ? " fresh" : ""}`, "data-seq": f.seq },
    el("span", { className: "dim", title: new Date(f.at).toLocaleString() }, timeOf(f.at / 1000)),
    el("span", { className: "port" }, arrow(f), ` ${f.name}`),
    el("span", { className: "done" }, done),
    el("span", { className: "dim" }, joined(whoOf(f), h && `${h.snr.toFixed(1)} dB`, h && plural(h.hops, "hop"))),
    (Array.isArray(what) ? what.length : what) ? el("div", { className: "what" }, what) : null);
}

// The box takes a code, 0x88 or 136, or the name of one seen: the first
// whose name is it, starts with it, or has it.
function codeAsked() {
  const v = $("f-code").value.trim();
  if (!v) return null;
  if (/^0x[0-9a-f]{1,2}$/i.test(v)) return parseInt(v, 16);
  if (/^\d{1,3}$/.test(v) && Number(v) < 256) return Number(v);
  const low = v.toLowerCase().replace(/\s+/g, "_");
  const names = [...codes.keys()];
  const hit = names.find((n) => n.toLowerCase() === low || n.toLowerCase() === `cmd_${low}`)
    ?? names.find((n) => n.toLowerCase().startsWith(low) || n.toLowerCase().startsWith(`cmd_${low}`))
    ?? names.find((n) => n.toLowerCase().includes(low));
  return hit ? codes.get(hit) : undefined;
}

function filterQuery() {
  const q = new URLSearchParams();
  for (const [key, id] of [["direction", "f-direction"], ["party", "f-party"], ["port", "f-port"]]) {
    const v = $(id).value.trim();
    if (v) q.set(key, v);
  }
  if (!$("f-ours").checked) q.set("heard", "true");
  const type = $("f-type").value;
  if (type) q.set("heard", "true"), q.set("payload_type", type);
  const code = codeAsked();
  if (code != null) q.set("code", String(code));
  return q;
}

// What the log shows, said beside the filters.
function drawFilterSaid() {
  const code = codeAsked();
  const parts = [];
  if (code === undefined) parts.push(el("span", { className: "warn" }, "no such frame seen"));
  else if (code != null) parts.push(`0x${code.toString(16).padStart(2, "0")}`);
  parts.push(`${frames.length}${frames.length >= LOG_SHOWN ? "+" : ""} shown`);
  if (!$("f-live").checked) parts.push(el("span", { className: "warn" }, "paused"));
  $("f-said").replaceChildren(...joined(...parts));
  placeSaid();
}

// When the filters take two lines, what the log shows is said at the end
// of the first, where there is room, rather than after the switches. It
// takes two when they would not fit in one, the saying included: measured
// item by item, so moving the saying never changes the answer.
const logTools = $("f-said").closest(".config-tools");
function placeSaid() {
  const group = logTools.querySelector(".tool-group");
  if (!logTools.offsetWidth || !matchMedia("(min-width: 760px)").matches) return logTools.classList.remove("wrapped");
  const gap = parseFloat(getComputedStyle(logTools).columnGap) || 16;
  const width = (items) => items.reduce((n, e) => n + e.offsetWidth, 0) + gap * (items.length - 1);
  const first = [...logTools.children].filter((e) => e !== group);
  const wrapped = width(first) + gap + width([...group.children]) > logTools.clientWidth;
  logTools.classList.toggle("wrapped", wrapped);
  const find = logTools.querySelector(".find");
  $("f-said").style.top = wrapped ? `${find.offsetTop + (find.offsetHeight - $("f-said").offsetHeight) / 2}px` : "";
}
new ResizeObserver(placeSaid).observe(logTools);

// The frame chosen with j and k, which enter opens.
let chosenSeq = null;

function drawFrames(freshAbove = Infinity) {
  const fresh = (f) => f.seq > freshAbove;
  const none = filterQuery().size || codeAsked() === undefined ? "nothing matches" : "no frames yet";
  $("frames-rows").replaceChildren(...(frames.length
    ? frames.map((f) => frameRow(f, fresh(f)))
    : [el("tr", {}, el("td", { colSpan: 9, className: "empty" }, none))]));
  $("frames-lines").replaceChildren(...(frames.length
    ? frames.map((f) => frameLine(f, fresh(f)))
    : [el("p", { className: "empty" }, none)]));
  drawFilterSaid();
}

function stepFrame(by) {
  if (!frames.length) return;
  const at = frames.findIndex((f) => f.seq === chosenSeq);
  const next = at < 0 ? 0 : Math.max(0, Math.min(frames.length - 1, at + by));
  chosenSeq = frames[next].seq;
  for (const row of document.querySelectorAll("#frames-rows tr.chosen")) row.classList.remove("chosen");
  const row = document.querySelector(`#frames-rows tr[data-seq="${chosenSeq}"]`);
  row?.classList.add("chosen");
  row?.scrollIntoView({ block: "nearest" });
}

const learn = (page) => page.forEach((f) => codes.set(f.name, f.code));

// Grows whenever the log, or the status page's, is read anew, so an answer
// to the filters before is told apart and dropped.
let framesAsked = 0;

// New ones on top, unless paused.
async function loadFrames() {
  if (!$("f-live").checked && frames.length) return;
  // A name that is no frame's shows nothing, not everything.
  if (codeAsked() === undefined) {
    frames = [];
    $("frames-more").hidden = true;
    return drawFrames();
  }
  const q = filterQuery();
  const newest = frames[0]?.seq;
  q.set("limit", "100");
  if (newest) q.set("after", newest);
  const asked = framesAsked;
  const page = await api(`/frames?${q}`);
  // The filters changed while it was on its way: it answers the old ones.
  if (asked !== framesAsked) return;
  learn(page);
  if (!newest) $("frames-more").hidden = page.length < 100;
  frames = [...page, ...frames].slice(0, LOG_SHOWN);
  drawFrames(newest ?? Infinity);
}

function reloadFrames() {
  framesAsked++;
  frames = [];
  chosenSeq = null;
  refresh("frames");
}
// What only our own frames have turns them on: a way to the radio, a who,
// a port, or a code that is not LOG_DATA, the packets heard.
const LOG_DATA = 0x88;
function reloadOurs() {
  const code = codeAsked();
  const ours = $("f-direction").value === "to_radio" || $("f-party").value || $("f-port").value
    || (code != null && code !== LOG_DATA);
  if (ours && !$("f-ours").checked) setOurs(true);
  else reloadFrames();
}
for (const id of ["f-direction", "f-party", "f-port"]) $(id).addEventListener("change", () => ($(id).blur(), reloadOurs()));
// The box filters as it is typed, a moment after the last key.
let codeTyping;
$("f-code").addEventListener("input", () => {
  clearTimeout(codeTyping);
  codeTyping = setTimeout(reloadOurs, 300);
});
$("f-code").addEventListener("keydown", (e) => e.key === "Enter" && e.target.blur());
$("f-live").addEventListener("change", () => ($("f-live").checked ? refresh("frames") : drawFilterSaid()));

// The older ones come as the end of the log comes into sight, a page at a
// time, while there are more.
let readingOlder = false;
async function loadOlder() {
  const oldest = frames[frames.length - 1]?.seq;
  if (!oldest || readingOlder || $("frames-more").hidden) return;
  readingOlder = true;
  try {
    const q = filterQuery();
    q.set("limit", "100");
    q.set("before", oldest);
    const asked = framesAsked;
    const page = await api(`/frames?${q}`);
    if (asked !== framesAsked) return;
    learn(page);
    frames.push(...page);
    $("frames-more").hidden = page.length < 100;
    drawFrames();
  } catch (e) {
    console.warn(e);
  } finally {
    readingOlder = false;
  }
  // Still in sight, with a page too short to push it away: one more.
  older.unobserve($("frames-more"));
  older.observe($("frames-more"));
}
const older = new IntersectionObserver((seen) => seen.some((s) => s.isIntersecting) && loadOlder(), { rootMargin: "0px 0px 300px 0px" });
older.observe($("frames-more"));

// On a narrow screen the numbers past the first are a click away.
$("tf-more").addEventListener("click", () => {
  const open = $("tf-numbers").classList.toggle("open");
  $("tf-more").setAttribute("aria-expanded", String(open));
  // Its charts are drawn at the width they now have.
  if (open) refresh("stats");
});
// The charts follow the window's width.
let resizing;
addEventListener("resize", () => {
  clearTimeout(resizing);
  resizing = setTimeout(() => {
    if (current === "status") drawStatus();
    if (current === "radio") drawRadio();
    if (current === "traffic") refresh("stats");
  }, 200);
});

// --- The frame inspector ---

// A frame opened, from any list of them but a window's: who and what,
// every field it carries, and its bytes.
async function showFrame(seq) {
  $("packet-head").replaceChildren();
  $("packet-title").textContent = "frame";
  $("packet-body").replaceChildren(el("p", { className: "empty" }, "…"));
  if (!$("packet-dialog").open) $("packet-dialog").showModal();
  let d;
  try {
    d = await api(`/frames/${seq}`);
  } catch {
    $("packet-body").replaceChildren(el("p", { className: "empty" }, "gone from the log: it keeps the last frames only"));
    return;
  }
  const h = d.heard;
  $("packet-head").replaceChildren(arrow(d), el("span", { className: "dim" }, ` ${whoOf(d)}`));
  $("packet-title").textContent = d.name;
  const hex = (n) => `0x${n.toString(16).padStart(2, "0")}`;
  const parts = [
    d.summary || h ? el("p", { className: "said-summary" }, whatOf(d)) : null,
    el("dl", { className: "kv packet-kv" }, ...kv([
      ["when", `${new Date(d.at).toLocaleString()} · ${ago(Math.floor(d.at / 1000))}`],
      ["way", d.direction === "to_radio" ? "to the radio" : "from the radio"],
      ["code", `${d.name} · ${hex(d.code)}`],
      d.direction === "to_radio" ? ["from", party(d.origin) || "—"] : ["went to", party(d.delivery) || "—"],
      ["size", `${d.size} bytes`],
      d.outcome ? ["outcome", outcome(d)] : null,
      h ? ["signal", `snr ${h.snr.toFixed(2)} dB · rssi ${h.rssi} dBm`] : null,
      h ? ["packet", joined(h.payload_type, h.route.replace(/_/g, " "), `${h.size} bytes`)] : null,
      h ? ["hops", h.hops ? `${h.hops}: ${h.path.join(" → ")}` : "heard from its sender"] : null,
    ])),
  ];
  if (d.fields.length) {
    parts.push(el("h3", {}, "fields"), el("div", { className: "card" }, d.fields.map((f) =>
      el("div", { className: "field" }, el("span", { className: "label" }, f.name), el("span", { className: "value" }, f.value)))));
  }
  const bytesBlock = (title, text) => {
    const copy = el("button", { type: "button", className: "copy" }, "copy");
    copy.addEventListener("click", async () => {
      try {
        await navigator.clipboard.writeText(text);
        copy.textContent = "copied";
      } catch {
        said("the browser keeps the clipboard here: select the bytes instead", "bad");
      }
    });
    return [el("h3", {}, title, el("span", { className: "faint" }, ` · ${text.length / 2}`), copy),
      el("code", { className: "hex" }, text.match(/.{1,2}/g).join(" "))];
  };
  if (d.payload) parts.push(...bytesBlock("packet payload", d.payload));
  if (d.bytes) parts.push(...bytesBlock("frame bytes", d.bytes));
  $("packet-body").replaceChildren(...parts.filter(Boolean));
}

$("packet-close").addEventListener("click", () => $("packet-dialog").close());
$("packet-dialog").addEventListener("click", (e) => e.target === $("packet-dialog") && $("packet-dialog").close());
// A frame in a list opens on a click; never from a window, so no window
// opens over another.
document.addEventListener("click", (e) => {
  const row = e.target.closest("[data-seq]");
  if (!row || e.target.closest("[data-node], dialog, a, button")) return;
  showFrame(Number(row.dataset.seq));
});

// --- Stats ---

let stats = null;

const cacheShare = (c) => (c.from_apps ? `${Math.round((c.cached / c.from_apps) * 100)} %` : "—");
const hourLabel = (b) => new Date(b.start * 1000).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", hourCycle: "h23" });
const typeBars = (types, n) => barList(types.slice(0, n).map((t) =>
  ({ label: t.payload_type, heard: t.count, sent: 0, title: `${t.count} heard · ${bytes(t.bytes)}` })));

async function loadStats() {
  stats = await api("/stats");
  const c = stats.counts, heard = stats.heard;
  $("tf-title").textContent = `since ${hm(stats.since)}`;
  $("tf-legend").replaceChildren(legend());
  $("tf-figures").replaceChildren(
    figure(heard.packets.toLocaleString(), "heard", `${bytes(heard.bytes)} of payload`),
    figure(stats.sent.toLocaleString(), "sent", "Packets the radio took to send for the apps and the panel"),
    figure(c.from_apps.toLocaleString(), "commands", `From the apps · ${c.from_splitter} of the splitter's own · ${c.from_panel} from the panel`),
    figure(cacheShare(c), "from cache", c.from_apps ? `${c.cached} of the apps' ${c.from_apps} commands answered without asking the radio` : "the apps asked nothing yet"));
  $("stats-hourly").replaceChildren(columns(stats.hourly, hourLabel, { W: chartWidth("stats-hourly"), H: 40, every: 6 }));

  // Types: the first five; routes: a line.
  const TYPES_SHOWN = 5;
  const rest = heard.types.slice(TYPES_SHOWN);
  $("stats-types").replaceChildren(...(heard.types.length
    ? [typeBars(heard.types, TYPES_SHOWN),
      rest.length ? el("p", { className: "faint chart-note", title: rest.map((t) => `${t.payload_type} ${t.count}`).join("\n") },
        `and ${rest.length} more, ${rest.reduce((n, t) => n + t.count, 0)} packets`) : ""]
    : [el("p", { className: "faint" }, "nothing heard yet")]));
  $("stats-routes").replaceChildren(...(heard.packets ? joined(`${heard.flood} flood`, `${heard.direct} direct`) : []));

  // Hops: a bar each, straight from the sender to the most seen, 8 at
  // least; a MeshCore path goes up to 64, the last counting those and more.
  // The labels thin out as the bars grow in number.
  const cap = heard.hops.length - 1;
  const most = heard.hops.reduce((m, n, i) => (n ? i : m), 0);
  const hops = heard.hops.slice(0, Math.max(8, most) + 1)
    .map((n, i) => ({ label: i === 0 ? "d" : i === cap ? `${i}+` : String(i), heard: n, sent: 0 }));
  const every = hops.length <= 12 ? 1 : hops.length <= 24 ? 2 : hops.length <= 48 ? 5 : 10;
  $("stats-hops").replaceChildren(columns(hops, (b) => b.label, { W: chartWidth("stats-hops"), H: 32, every, single: true }));
  const sig = heard.signal;
  const range = (min, avg, max, digits, unit) => `${avg.toFixed(digits)} ${unit} (${min.toFixed(digits)}…${max.toFixed(digits)})`;
  $("stats-signal").replaceChildren(...kv([
    ["snr", sig.snr_avg == null ? "—" : el("span", { title: `Of the ${sig.direct} heard from their sender` }, range(sig.snr_min, sig.snr_avg, sig.snr_max, 1, "dB"))],
    ["rssi", sig.rssi_avg == null ? "—" : range(sig.rssi_min, sig.rssi_avg, sig.rssi_max, 0, "dBm")],
    ["direct", `${sig.direct} heard from their sender`],
  ]));

  // Commands: the most used; the pushes and the apps in a line.
  $("stats-commands").replaceChildren(...(stats.commands.length ? stats.commands.slice(0, 6).map((k) => line(
    el("span", { className: "name clip", title: k.name }, k.name.replace(/^CMD_/, "")),
    el("span", { className: "dim" }, joined(String(k.count), k.cached && `${k.cached} cache`,
      k.errors && el("span", { className: "bad" }, `${k.errors} err`), k.timeouts && el("span", { className: "bad" }, `${k.timeouts} lost`)))))
    : [el("p", { className: "faint" }, "nothing asked yet")]));
  $("stats-apps").replaceChildren(...(stats.apps.length
    ? joined(...stats.apps.map((a) => el("span", { title: `${a.commands} commands · ${a.cached} from cache · ${a.errors} refused · ${a.timeouts} unanswered · ${a.sent} sent` },
      el("span", { className: "faint" }, `${a.app || "app"} ${a.port} `), `${a.commands}`, a.errors ? el("span", { className: "bad" }, ` ${a.errors}✗`) : "")))
    : [el("span", { className: "faint" }, "no app asked anything yet")]));

  // The log's filters offer what has been seen.
  const pick = $("f-type");
  const was = pick.value;
  pick.replaceChildren(el("option", { value: "" }, "any"),
    ...heard.types.map((t) => el("option", { value: t.payload_type }, t.payload_type)));
  pick.value = [...pick.options].some((o) => o.value === was) ? was : "";
  drawStatus();
}

// --- Apps ---

let clients = { ports: [], apps: [], anonymous: [] };

async function loadClients() {
  clients = await api("/clients");
  drawStatus();
  // The log's port filter follows them.
  const pick = $("f-port");
  const was = pick.value;
  const ports = [...new Set([...clients.ports, ...clients.apps.map((a) => a.port)])].sort((a, b) => a - b);
  pick.replaceChildren(el("option", { value: "" }, "any"), ...ports.map((p) => el("option", { value: String(p) }, String(p))));
  pick.value = was;

  // A block per port: each app known on it, who is connected or when it
  // was last, what it has waiting; forgetting it, when it is away.
  $("apps-lines").replaceChildren(...(ports.length ? ports.map((port) => {
    const apps = clients.apps.filter((a) => a.port === port);
    const anonymous = clients.anonymous.filter((a) => a.port === port);
    const busy = apps.some((a) => a.connections.length) || anonymous.length;
    const lines = [
      ...apps.map((app) => {
        const forget = !app.connections.length
          ? el("button", {
              type: "button", className: "small danger", textContent: "forget",
              title: "If this app connects here again it is new: it gets nothing of what came meanwhile",
              onclick: () => confirm(`Forget ${app.app} on port ${port}? If it connects again it gets nothing of what came meanwhile.`) &&
                act("DELETE", `/clients/${port}/${encodeURIComponent(app.app)}`, `${app.app} on ${port} is forgotten`),
            })
          : "";
        const who = app.connections.length
          ? app.connections.map((c) => el("div", { className: "dim" }, el("span", { className: "ok" }, "● "), c.peer, ` · ${since(c.connected_at)}`))
          : [el("div", { className: "dim" }, app.last_connected_at ? `away · last ${ago(app.last_connected_at)}` : "away")];
        return el("div", { className: "app-ident" },
          el("div", { className: "grow" }, el("b", {}, app.app), ...who,
            app.missed ? el("div", { className: "warn" }, `${plural(app.missed, "message")} waiting for it`) : ""),
          forget);
      }),
      ...anonymous.map((a) => el("div", { className: "app-ident" },
        el("div", { className: "grow" }, el("span", { className: "faint" }, "not said who it is yet"),
          el("div", { className: "dim" }, el("span", { className: "warn" }, "◐ "), a.peer, ` · ${since(a.connected_at)}`)))),
    ];
    return el("div", { className: "line-row app-line" },
      el("span", { className: `n4 ${busy ? "ok" : "faint"}` }, String(port)),
      el("div", { className: "grow" }, ...(lines.length ? lines : [el("div", { className: "dim" }, "nobody, ever")]),
        clients.ports.includes(port) ? "" : el("div", { className: "faint" }, "not listened on")));
  }) : [el("p", { className: "faint" }, "…")]));
}

// --- Activity: what the splitter logged ---

let activity = [];

// An entry on a line: when, how grave (said only when it is), what, and
// its fields after it, wrapping as they need.
function activityRow(a, fresh) {
  const time = new Date(a.at);
  const fields = a.fields.map((f) => el("span", { className: "field" }, el("span", { className: "k" }, `${f.key}=`), f.value));
  return el("div", { className: `entry ${a.level}${fresh ? " fresh" : ""}` },
    el("time", { title: time.toLocaleString() }, timeOf(a.at / 1000)),
    el("span", { className: "level" }, a.level === "info" ? "" : a.level),
    el("span", { className: "what" }, el("span", { className: "msg" }, a.message), ...fields));
}

function drawActivity(freshAbove = Infinity) {
  const find = $("a-find").value.trim().toLowerCase();
  const shown = find
    ? activity.filter((a) => [a.message, ...a.fields.map((f) => `${f.key}=${f.value}`)].join(" ").toLowerCase().includes(find))
    : activity;
  $("activity-rows").replaceChildren(...(shown.length
    ? shown.map((a) => activityRow(a, a.seq > freshAbove))
    : [el("p", { className: "empty" }, activity.length ? "nothing matches" : "nothing yet")]));
  $("a-said").replaceChildren(...joined(`${shown.length} shown`, !$("a-live").checked && el("span", { className: "warn" }, "paused")));
}

// New ones on top, unless paused.
async function loadActivity() {
  if (!$("a-live").checked && activity.length) return;
  const q = new URLSearchParams({ limit: "1000" });
  const level = $("a-level").value;
  if (level) q.set("level", level);
  const newest = activity[0]?.seq;
  if (newest) q.set("after", newest);
  const page = await api(`/activity?${q}`);
  activity = [...page, ...activity].slice(0, 1000);
  drawActivity(newest ?? Infinity);
  drawStatus();
}

$("a-level").addEventListener("change", () => ((activity = []), refresh("activity")));
$("a-find").addEventListener("input", () => drawActivity());
$("a-live").addEventListener("change", () => ($("a-live").checked ? refresh("activity") : drawActivity()));

// --- Database ---

let db = null;

async function loadDatabase() {
  db = await api("/database");
  drawStatus();
  $("database-figures").replaceChildren(
    figure(bytes(db.size), db.free ? `${bytes(db.free)} to give back` : "size"),
    figure(String(db.messages), "messages"),
    figure(String(db.clients), "apps remembered"));
  const msgs = db.messages ? `messages from ${clock(db.oldest_message)} to ${clock(db.newest_message)}` : "no messages kept";
  const hours = db.hours ? `${db.hours.toLocaleString()} hours of charts since ${clock(db.first_hour)}` : "";
  $("database-span").replaceChildren(...joined(msgs, hours, `${plural(db.contacts, "contact")} and ${plural(db.channels, "channel slot")} cached`,
    db.raw_rx && `${db.raw_rx.toLocaleString()} raw frames recorded`));
}

// --- MQTT: the brokers the radio publishes what it hears to ---

const LINKS = {
  connected: ["ok", "●", "connected"],
  connecting: ["warn", "◐", "connecting"],
  radio: ["faint", "○", "waiting for the radio"],
  waiting: ["bad", "●", "not connected"],
};

async function loadMqtt() {
  const mqtt = await api("/mqtt");
  $("mqtt-block").hidden = !mqtt.brokers.length;
  $("mqtt-lines").replaceChildren(...mqtt.brokers.map((b) => {
    const [tone, dot, said] = LINKS[b.link] ?? ["faint", "○", b.link];
    const state = b.link === "connected" ? `${said} ${since(b.since)} · ${b.version}` : said;
    const sent = b.packets
      ? `${plural(b.packets, "packet")} published · last ${ago(b.last_packet)}`
      : "no packet published yet";
    return el("div", { className: "line-row app-line" },
      el("span", { className: tone, title: said }, dot),
      el("div", { className: "grow" },
        el("b", {}, b.name),
        el("div", { className: "dim" }, state),
        b.topic ? el("div", { className: "dim clip", title: b.topic }, b.topic) : "",
        el("div", { className: "dim" }, sent),
        b.last_error && b.link !== "connected" ? el("div", { className: "bad" }, b.last_error) : ""));
  }));
}

// --- Doing things ---

const DOINGS = {
  resync: () => act("POST", "/radio/resync", "reading its contacts and channels again"),
  time: () => act("POST", "/radio/time", radio?.clock?.ahead > 2
    ? "time sent, but MeshCore only moves its clock forward: it stays ahead"
    : "the splitter's time sent; its clock is read back"),
  advert: () => act("POST", "/radio/advert", "advert sent to the nodes that hear it straight"),
  flood: () => confirm("Send a flood advert? Every repeater that hears it passes it on: the whole mesh hears of this node.") &&
    act("POST", "/radio/advert?flood=true", "flood advert sent"),
  console: () => openCli(),
  reboot: () => confirm("Reboot the radio? Every app loses it until it is back, in a few seconds.") &&
    act("POST", "/radio/reboot", "it reboots; the splitter reconnects on its own"),
  vacuum: () => act("POST", "/database/vacuum", (d) => `done, ${bytes(d.size)} now`).then((ok) => ok && refresh("database")),
  "delete-older": () => {
    const days = Number($("older-days").value);
    if (!(days >= 1)) return said("✗ give the days, 1 or more", "bad");
    return confirm(`Delete the messages older than ${days} days? The apps that were away will not get them.`) &&
      act("DELETE", `/messages?older_than_days=${days}`, (r) => `${r.deleted} deleted`).then((ok) => ok && reloadMessages());
  },
  "delete-all": () => confirm("Delete every message kept? The apps that were away will not get them.") &&
    act("DELETE", "/messages", (r) => `${r.deleted} deleted`).then((ok) => ok && reloadMessages()),
};

for (const button of document.querySelectorAll("[data-do]")) {
  button.addEventListener("click", async () => {
    button.disabled = true;
    try {
      await DOINGS[button.dataset.do]();
    } finally {
      button.disabled = false;
    }
  });
}

// --- The radio's console: a line goes, what it says comes back. What was
// said stays while the page does; the lines run, from one visit to the next.

const cliRun = (() => { try { return JSON.parse(kept.get("cli")) || []; } catch { return []; } })();
let cliStep = cliRun.length;

function openCli() {
  $("cli-who").textContent = radio?.self?.name || "";
  if (!$("cli-dialog").open) $("cli-dialog").showModal();
  $("cli-input").focus();
}

function cliSaid(...parts) {
  const box = $("cli-lines");
  const atEnd = box.scrollHeight - box.scrollTop - box.clientHeight < 40;
  const line = el("div", { className: "cli-said" }, ...parts);
  box.append(line);
  if (atEnd) box.scrollTop = box.scrollHeight;
  return line;
}

async function runCli(text) {
  if (cliRun[cliRun.length - 1] !== text) cliRun.push(text);
  cliRun.splice(0, cliRun.length - 50);
  kept.set("cli", JSON.stringify(cliRun));
  cliStep = cliRun.length;
  const box = $("cli-lines");
  box.append(el("div", { className: "cli-asked" }, el("span", { className: "prompt" }, "> "), text));
  const answer = cliSaid(el("span", { className: "faint" }, "…"));
  box.scrollTop = box.scrollHeight;
  let shown;
  try {
    const response = await fetch(`${API}/radio/cli`, {
      method: "POST", credentials: "same-origin",
      headers: { "Content-Type": "application/json" }, body: JSON.stringify({ line: text }),
    });
    if (response.status === 401) return location.reload();
    const body = await response.json().catch(() => ({}));
    if (!response.ok) shown = el("span", { className: "bad" }, `✗ ${REFUSALS[body.error] || body.error || response.status}`);
    else if (body.outcome === "reply") shown = body.text || el("span", { className: "faint" }, "(nothing)");
    else if (body.outcome === "refused") shown = el("span", { className: "bad" }, `✗ refused, error ${body.code}: an old firmware has no console here`);
    else if (body.outcome === "silent") shown = el("span", { className: "warn" }, /^reboot\b/.test(text) ? "it reboots, saying nothing; the splitter reconnects on its own" : "it said nothing in time");
    else shown = el("span", { className: "bad" }, "✗ the link to the radio went before it answered");
  } catch (e) {
    shown = el("span", { className: "bad" }, `✗ ${e.message}`);
  }
  answer.replaceChildren(shown);
  box.scrollTop = box.scrollHeight;
}

$("cli-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const text = $("cli-input").value.trim();
  if (!text) return;
  if (/^(reboot|erase)\b/.test(text) && !confirm(text.startsWith("reboot")
    ? "Reboot the radio? Every app loses it until it is back, in a few seconds."
    : "Erase the radio's file system? It loses its contacts, channels and settings.")) return;
  $("cli-input").value = "";
  $("cli-input").disabled = $("cli-run").disabled = true;
  try {
    await runCli(text);
  } finally {
    $("cli-input").disabled = $("cli-run").disabled = false;
    if ($("cli-dialog").open) $("cli-input").focus();
  }
});
$("cli-input").addEventListener("keydown", (e) => {
  if (e.key !== "ArrowUp" && e.key !== "ArrowDown") return;
  e.preventDefault();
  cliStep = Math.max(0, Math.min(cliRun.length, cliStep + (e.key === "ArrowUp" ? -1 : 1)));
  $("cli-input").value = cliRun[cliStep] ?? "";
});
$("cli-close").addEventListener("click", () => $("cli-dialog").close());

// After deleting, what is shown is read whole again.
function reloadMessages() {
  refresh("messages");
  refresh("database");
}

// --- Status: everything at a glance ---

// As many as fit a phone's glance; on a desk the list has its own scroll.
const statusFrames = () => (wide() ? 100 : 12);
let preview = [];

// Whether the live traffic shows only the packets the radio heard, kept in
// this browser: the same in status and in the log, one switch moves both.
// Our own frames, those between the apps, the splitter and the radio, are
// shown with the packets heard only when asked for: off, the lists show
// what the radio heard. Both lists start again, whichever is shown: the
// other reads itself anew, with the switch as it is, when it is shown.
function setOurs(on) {
  $("st-ours").checked = $("f-ours").checked = on;
  // A type is of packets heard: with ours on, any.
  if (on) $("f-type").value = "";
  kept.set("ours", on ? "yes" : null);
  framesAsked++;
  preview = [];
  frames = [];
  chosenSeq = null;
  // The one not shown is emptied, so it never shows the rows of before.
  if (current === "status") refresh("preview");
  else $("st-frames").replaceChildren(), $("st-lines").replaceChildren();
  if (current === "traffic") refresh("frames");
  else $("frames-rows").replaceChildren(), $("frames-lines").replaceChildren();
}
$("st-ours").checked = $("f-ours").checked = kept.get("ours") === "yes";
for (const id of ["st-ours", "f-ours"]) $(id).addEventListener("change", () => ($(id).blur(), setOurs($(id).checked)));
// A type chosen is of the packets heard: ours go off.
$("f-type").addEventListener("change", () => {
  $("f-type").blur();
  if ($("f-type").value && $("f-ours").checked) setOurs(false);
  else reloadFrames();
});

async function loadPreview() {
  const newest = preview[0]?.seq;
  const q = new URLSearchParams({ limit: String(statusFrames()) });
  if (newest) q.set("after", newest);
  if (!$("st-ours").checked) q.set("heard", "true");
  const asked = framesAsked;
  const page = await api(`/frames?${q}`);
  if (asked !== framesAsked) return;
  learn(page);
  preview = [...page, ...preview].slice(0, statusFrames());
  const none = $("st-ours").checked ? "nothing yet" : "nothing heard yet";
  const fresh = (f) => newest != null && f.seq > newest;
  $("st-frames").replaceChildren(...(preview.length
    ? preview.map((f) => frameRow(f, fresh(f)))
    : [el("tr", {}, el("td", { colSpan: 9, className: "empty" }, none))]));
  $("st-lines").replaceChildren(...(preview.length
    ? preview.map((f) => frameLine(f, fresh(f)))
    : [el("p", { className: "empty" }, none)]));
}

function drawStatus() {
  if (current !== "status") return;
  const me = radio?.self, dev = radio?.device;
  const [label, tone] = STATES[radio?.state] || [radio?.state ?? "…", ""];
  const samples = health?.samples ?? [];
  const s = lastOf(samples);
  $("st-radio").replaceChildren(...kv([
    ["link", [el("span", { className: tone }, label.replace(/^\S+ /, "")), radio ? ` · ${radio.backend}` : ""]],
    radio?.state === "waiting" ? ["why", el("span", { className: "bad" }, radio.last_error || "—")] : null,
    radio?.state === "waiting" && radio.next_attempt ? ["next try", inSecs(radio.next_attempt)] : null,
    radio?.up_since ? ["since", `${hm(radio.up_since)} · ${radio.losses === 1 ? "lost once" : `lost ${radio.losses} times`}`] : null,
    ["hardware", dev ? `${dev.model} · ${dev.firmware}` : "—"],
    ["lora", loraRow(me)],
    ["queue", radio?.queue.in_flight ? joined(radio.queue.in_flight, `${radio.queue.waiting} waiting`) : radio?.queue.waiting ? `${radio.queue.waiting} waiting` : "empty"],
    s?.millivolts || radio?.battery ? ["battery", volts(s?.millivolts ?? radio.battery.millivolts)] : null,
    s?.air_rx != null ? ["air", `${s.air_rx.toFixed(1)} % busy · ${s.air_tx.toFixed(2)} % sending`] : null,
    s?.noise_floor != null ? ["noise", `${s.noise_floor} dBm`] : null,
  ]));
  $("st-channels").replaceChildren(...channelLines(5));
  const utilPoints = samples.filter((x) => x.air_rx != null).map((x) => ({ at: x.at, v: x.air_rx }));
  const utilOpts = { ...CHARTS.util, W: chartWidth("st-util") };
  $("st-util").replaceChildren(dayHas("util")
    ? dayBars("util", utilPoints, utilOpts)
    : utilPoints.length
    ? hourBars(utilPoints, utilOpts)
    : el("p", { className: "faint" }, "not said yet: it takes two samples, two minutes apart"));

  if (stats) {
    const c = stats.counts;
    $("st-traffic-title").textContent = `traffic · since ${hm(stats.since)}`;
    $("st-figures").replaceChildren(
      figure(stats.heard.packets.toLocaleString(), "heard"),
      figure(stats.sent.toLocaleString(), "sent"),
      figure(c.from_apps.toLocaleString(), "app commands"),
      figure(cacheShare(c), "from cache"));
    $("st-hourly").replaceChildren(legend(), columns(stats.hourly, hourLabel, { W: chartWidth("st-hourly"), H: 64, every: 6 }));
    $("st-types").replaceChildren(stats.heard.types.length ? typeBars(stats.heard.types, 5) : el("p", { className: "faint" }, "nothing heard yet"));
    const thisHour = lastOf(stats.hourly);
    $("st-rate").textContent = thisHour ? `● ${thisHour.heard + thisHour.sent} this hour` : "";
  }

  const appLines = [
    ...clients.apps.flatMap((app) => (app.connections.length
      ? app.connections.map((conn) => line(el("span", { className: "ok n4" }, String(app.port)),
        el("span", { className: "grow" }, app.app, el("span", { className: "dim" }, ` · ${conn.peer} · ${since(conn.connected_at)}`))))
      : [line(el("span", { className: "faint n4" }, String(app.port)),
        el("span", { className: "grow dim" }, app.app, " · away", app.missed ? el("span", { className: "warn" }, ` · ${app.missed} waiting`) : ""))])),
    ...clients.anonymous.map((a) => line(el("span", { className: "warn n4" }, String(a.port)),
      el("span", { className: "grow dim" }, a.peer, " · not said who it is yet"))),
    ...clients.ports.filter((p) => !clients.apps.some((a) => a.port === p) && !clients.anonymous.some((a) => a.port === p))
      .map((p) => line(el("span", { className: "faint n4" }, String(p)), el("span", { className: "grow dim" }, "nobody, ever"))),
  ];
  $("st-apps").replaceChildren(...(appLines.length ? fewOf(appLines, 5, "splitter", "n4") : [el("p", { className: "faint" }, "…")]));

  const hourAgo = now() - 3600;
  const kinds = Object.keys(KINDS).map((k) => [k, contactList.filter((c) => c.node_type === k).length]).filter(([, n]) => n);
  $("st-mesh").replaceChildren(...kv([
    radio?.contacts?.full ? ["radio", el("span", { className: "warn", title: `Full since ${hm(radio.contacts.full.since)}: new nodes are not added` },
      `contacts full, ${radio.contacts.full.left_out} left out`)] : null,
    ["contacts", joined(heldSaid(),
      el("span", { className: "dim" }, kinds.map(([k, n]) => `${n} ${k}`).join(", ")))],
    ["last hour", `${contactList.filter((c) => c.last_advert > hourAgo).length} advertised`],
    ["channels", String(channels.length)],
    db ? ["kept", `${db.messages} messages · ${bytes(db.size)}`] : null,
  ]));

  const ACTIVITY_SHOWN = 10;
  $("st-activity").replaceChildren(...(activity.length ? activity.slice(0, ACTIVITY_SHOWN).map((a) =>
    line(el("time", { className: "faint", title: new Date(a.at).toLocaleString() }, hm(a.at / 1000)),
      el("span", {
        className: `grow clip ${a.level === "error" ? "bad" : a.level === "warn" ? "warn" : ""}`,
        title: [a.message, ...a.fields.map((f) => `${f.key}=${f.value}`)].join("\n"),
      }, a.message, ...a.fields.slice(0, 3).map((f) => el("span", { className: "kv-inline" }, ` ${f.key}=`, el("span", {}, f.value))))))
    : [el("p", { className: "faint" }, "nothing yet")]));
}

// --- Keeping it current ---

const LOADERS = {
  radio: loadRadio, clients: loadClients, contacts: loadContacts, channels: loadChannels, messages: loadMessages,
  database: loadDatabase, mqtt: loadMqtt, frames: loadFrames, stats: loadStats, health: loadHealth, activity: loadActivity, preview: loadPreview,
};
// What each section needs read when it is shown, beyond what is always kept current.
const SHOWN = {
  status: ["health", "stats", "preview"], radio: ["health"],
  traffic: ["stats", "frames"], splitter: ["activity", "database", "mqtt"],
};
function refreshShown() {
  for (const kind of SHOWN[current] || []) refresh(kind);
}
const pending = new Map();

// Draw a kind again, at most once per REDRAW_MS: a burst of changes is
// one more read, after the first.
function refresh(kind) {
  if (pending.has(kind)) {
    pending.get(kind).again = true;
    return;
  }
  const entry = { again: false };
  pending.set(kind, entry);
  LOADERS[kind]().catch((e) => console.warn(e)).finally(() => {
    setTimeout(() => {
      pending.delete(kind);
      if (entry.again) refresh(kind);
    }, REDRAW_MS);
  });
}

function refreshAll() {
  // Names and channels first: the rest shows them.
  Promise.all([loadContacts(), loadChannels(), loadRadio()]).catch(() => {}).finally(() => {
    for (const kind of ["clients", "messages", "database", "stats"]) refresh(kind);
    framesAsked++;
    frames = [];
    preview = [];
    activity = [];
    refresh("activity");
    refreshShown();
  });
}

function live() {
  const events = new EventSource(`${API}/events`);
  events.onopen = () => ($("live-tag").hidden = true);
  // The browser tries again by itself; the page says it meanwhile.
  events.onerror = () => ($("live-tag").hidden = false);
  events.addEventListener("resync", refreshAll);
  events.addEventListener("radio", () => {
    refresh("radio");
    if (current === "splitter") refresh("mqtt");
  });
  events.addEventListener("clients", () => refresh("clients"));
  events.addEventListener("contacts", () => refresh("contacts"));
  events.addEventListener("channels", () => refresh("channels"));
  events.addEventListener("frame", () => {
    if (current === "traffic") refresh("frames");
    if (current === "status") refresh("preview");
    if (current === "status" || current === "traffic") refresh("stats");
    if (current === "splitter") refresh("mqtt");
  });
  events.addEventListener("activity", () => refresh("activity"));
  events.addEventListener("message", () => {
    refresh("messages");
    refresh("database");
    // What each app missed moves with every message.
    refresh("clients");
  });
}

show(location.hash.slice(1));
live();
// The radio's clock goes on between reads.
setInterval(() => {
  if (current === "radio" && radio?.clock && $("rd-clock")) $("rd-clock").textContent = radioTime();
}, 1000);
// Relative times ("3m ago") get old: draw again now and then.
setInterval(() => {
  refresh("radio");
  if (current === "splitter") {
    refresh("clients");
    refresh("mqtt");
  }
  if (current === "contacts") drawContacts();
  if (current === "status" || current === "traffic") refresh("stats");
  // The splitter asks the radio how it is every two minutes.
  if (current === "status" || current === "radio") refresh("health");
  if (current === "chat") drawChats();
}, 15000);
