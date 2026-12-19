"use strict";

(function () {
  const BASE = location.pathname.replace(/\/+$/, "");
  const api = (p) => BASE + (String(p).startsWith("/") ? p : "/" + p);

  if (new URLSearchParams(location.search).get("embed") === "1") {
    document.body.classList.add("embed");
  }

  const THEMES = [
    { id: "dusk", label: "Theme: Dusk" },
    { id: "daylight", label: "Theme: Daylight" },
    { id: "night", label: "Theme: Night Red" },
  ];
  const THEME_STORAGE_KEY = "howlink.theme";
  const COMPOSE_KINDS = ["text", "image", "file", "position"];
  const CLEAN_IMPAIRMENTS = {
    snr_db: 20,
    fade_depth_db: 0,
    fade_hz: 0,
    drop_pct: 0,
  };
  const textEncoder = new TextEncoder();

  const state = {
    station: { callsign: "N0CALL", ssid: 0, grid: "", latitude: null, longitude: null },
    sandbox: false,
    impairments: { snr_db: 24, fade_depth_db: 0, fade_hz: 0, drop_pct: 0 },
    profiles: [],
    rigs: {},
    links: [],
    linksById: new Map(),
    contacts: [],
    contactsById: new Map(),
    envelopes: [],
    envelopesById: new Map(),
    peers: [],
    relayAudit: [],
    filterLinkId: null,
    filterContactId: null,
    filterPeer: null,
    searchQuery: "",
    composerKind: "text",
    composerImageFile: null,
    composerFile: null,
    forwardingEnvelopeId: null,
    sseConnected: false,
    authRequired: false,
    waterfallHasData: false,
    selectedRadarTargetKey: null,
  };

  // Active live SSTV RX frames keyed by `${link_id}:${frame_id}`
  const liveSstvFrames = new Map();
  let waterfallLut = null;
  let eventSource = null;
  let sseHasOpenedOnce = false;
  let lastRigSignature = "";

  // Hybrid Voice PTT recorder state
  let pttRecorder = null;
  let pttStream = null;
  let pttAudioCtx = null;
  let pttAnalyser = null;
  let pttRaf = null;
  let pttChunks = [];
  let pttDownAt = 0;
  let pttLatched = false;
  let pttCancelled = false;

  // Live FastBW slow-scan video streamer state
  let fastbwStreaming = false;
  let fastbwAbort = null;
  let fastbwStream = null;
  let fastbwVideoEl = null;
  let fastbwBatchCount = 0;
  let fastbwFrameCount = 0;

  // ---------------------------------------------------------------------------
  // Safe DOM helpers (pure DOM APIs only)
  // ---------------------------------------------------------------------------
  function $(id) {
    return document.getElementById(id);
  }

  function clearNode(node) {
    if (node) {
      node.replaceChildren();
    }
  }

  function el(tag, props, ...children) {
    const node = document.createElement(tag);
    if (props) {
      for (const [key, val] of Object.entries(props)) {
        if (val === undefined || val === null) continue;
        if (key === "className") {
          node.className = val;
        } else if (key === "textContent") {
          node.textContent = String(val);
        } else if (key === "hidden") {
          node.hidden = Boolean(val);
        } else if (key === "disabled") {
          node.disabled = Boolean(val);
        } else if (key === "checked") {
          node.checked = Boolean(val);
        } else if (key === "value") {
          node.value = String(val);
        } else if (key === "dataset" && typeof val === "object") {
          for (const [dk, dv] of Object.entries(val)) {
            node.dataset[dk] = String(dv);
          }
        } else if (key === "on" && typeof val === "object") {
          for (const [ev, handler] of Object.entries(val)) {
            node.addEventListener(ev, handler);
          }
        } else {
          node.setAttribute(key, String(val));
        }
      }
    }
    for (const child of children) {
      if (child === null || child === undefined || child === false) continue;
      if (typeof child === "string" || typeof child === "number") {
        node.appendChild(document.createTextNode(String(child)));
      } else {
        node.appendChild(child);
      }
    }
    return node;
  }

  function svgEl(tag, attrs, ...children) {
    const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
    if (attrs) {
      for (const [key, val] of Object.entries(attrs)) {
        if (val === undefined || val === null) continue;
        if (key === "className") {
          node.setAttribute("class", String(val));
        } else if (key === "textContent") {
          node.textContent = String(val);
        } else if (key === "on" && typeof val === "object") {
          for (const [ev, handler] of Object.entries(val)) {
            node.addEventListener(ev, handler);
          }
        } else {
          node.setAttribute(key, String(val));
        }
      }
    }
    for (const child of children) {
      if (child === null || child === undefined || child === false) continue;
      if (typeof child === "string" || typeof child === "number") {
        node.appendChild(document.createTextNode(String(child)));
      } else {
        node.appendChild(child);
      }
    }
    return node;
  }

  // ---------------------------------------------------------------------------
  // Live Monospace Ether Log
  // ---------------------------------------------------------------------------
  function logEther(cls, text) {
    const box = $("ether");
    if (!box) return;
    const stamp = new Date().toLocaleTimeString([], {
      hour12: false,
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
    });
    const entry = el("div", {
      className: cls || "sys",
      textContent: `${stamp}  ${text}`,
    });
    box.appendChild(entry);
    while (box.childElementCount > 150) {
      box.firstChild.remove();
    }
    box.scrollTop = box.scrollHeight;
  }

  function summarizeEnvelopeForLog(env) {
    const link = env.link_id || "?";
    const mode = env.mode ? `/${env.mode}` : "";
    const kind = String(env.kind || "text").toLowerCase();
    const party =
      String(env.direction || "rx").toLowerCase() === "tx"
        ? `-> ${env.recipient || "broadcast"}`
        : `from ${env.sender || "?"}`;
    const body = env.text
      ? ` "${String(env.text).replace(/\s+/g, " ").slice(0, 48)}"`
      : "";
    return `${link}${mode} ${kind} ${party}${body}`;
  }

  // ---------------------------------------------------------------------------
  // Formatting & Radio Math Helpers
  // ---------------------------------------------------------------------------
  function utf8ByteLength(str) {
    return textEncoder.encode(str || "").length;
  }

  function formatFreqHz(hz) {
    const n = Number(hz);
    if (!Number.isFinite(n) || n <= 0) return "---.--- MHz";
    const mhz = n / 1e6;
    return `${mhz.toFixed(6).replace(/0+$/, "").replace(/\.$/, ".0")} MHz`;
  }

  function parseFreqInput(raw) {
    const s = String(raw || "").trim().toLowerCase().replace(/\s+/g, "");
    if (!s) return null;
    if (s.endsWith("mhz") || s.endsWith("m")) {
      const num = parseFloat(s.replace(/(mhz|m)$/, ""));
      return Number.isFinite(num) && num > 0 ? Math.round(num * 1e6) : null;
    }
    if (s.endsWith("khz") || s.endsWith("k")) {
      const num = parseFloat(s.replace(/(khz|k)$/, ""));
      return Number.isFinite(num) && num > 0 ? Math.round(num * 1e3) : null;
    }
    if (s.endsWith("hz")) {
      const num = parseFloat(s.replace(/hz$/, ""));
      return Number.isFinite(num) && num > 0 ? Math.round(num) : null;
    }
    const num = parseFloat(s);
    if (!Number.isFinite(num) || num <= 0) return null;
    if (s.includes(".") || num < 1000) {
      return Math.round(num * 1e6);
    }
    return Math.round(num);
  }

  function formatTime(ts) {
    const d = new Date((Number(ts) || 0) * 1000);
    if (Number.isNaN(d.getTime())) return "--:--:--";
    return d.toLocaleTimeString([], {
      hour12: false,
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
    });
  }

  function formatRelativeAge(tsSeconds) {
    const sec = Number(tsSeconds);
    if (!Number.isFinite(sec) || sec <= 0) return "";
    const age = Math.max(0, Math.floor(Date.now() / 1000 - sec));
    if (age < 60) return `${age}s ago`;
    if (age < 3600) return `${Math.floor(age / 60)}m ago`;
    return `${Math.floor(age / 3600)}h ago`;
  }

  function formatBytes(n) {
    const v = Number(n);
    if (!Number.isFinite(v) || v < 0) return "";
    if (v < 1024) return `${v} B`;
    if (v < 1024 * 1024) return `${(v / 1024).toFixed(1)} KB`;
    return `${(v / (1024 * 1024)).toFixed(2)} MB`;
  }

  function formatKb(bytes) {
    return (Number(bytes) / 1024).toFixed(1);
  }

  function ownStationCall() {
    const st = state.station || {};
    const call = st.callsign || "N0CALL";
    const ssid = Number(st.ssid || 0);
    return ssid > 0 ? `${call}-${ssid}` : call;
  }

  function toMaidenhead6(lat, lon) {
    const la = Number(lat);
    const lo = Number(lon);
    if (!Number.isFinite(la) || !Number.isFinite(lo)) return "------";
    if (la < -90 || la > 90 || lo < -180 || lo > 180) return "------";

    const adjLon = Math.min(359.999999, Math.max(0, lo + 180));
    const adjLat = Math.min(179.999999, Math.max(0, la + 90));

    const fLon = Math.floor(adjLon / 20);
    const fLat = Math.floor(adjLat / 10);
    const sLon = Math.floor((adjLon % 20) / 2);
    const sLat = Math.floor(adjLat % 10);
    const subLon = Math.floor((adjLon % 2) * 12);
    const subLat = Math.floor((adjLat % 1) * 24);

    const A = "A".charCodeAt(0);
    const a = "a".charCodeAt(0);
    return (
      String.fromCharCode(A + fLon) +
      String.fromCharCode(A + fLat) +
      String(sLon) +
      String(sLat) +
      String.fromCharCode(a + subLon) +
      String.fromCharCode(a + subLat)
    );
  }

  function extractPosition(env) {
    const rf = env.rf_meta || {};
    const raw = env.raw_meta || {};
    const nested = raw.position || {};
    const lat = rf.lat ?? raw.lat ?? nested.lat;
    const lon = rf.lon ?? raw.lon ?? nested.lon;
    const alt = rf.alt_m ?? raw.alt_m ?? nested.alt_m ?? rf.alt ?? raw.alt;
    if (lat === undefined || lat === null || lon === undefined || lon === null) {
      return null;
    }
    const la = Number(lat);
    const lo = Number(lon);
    if (!Number.isFinite(la) || !Number.isFinite(lo)) return null;
    return {
      lat: la,
      lon: lo,
      alt_m: alt !== undefined && alt !== null && Number.isFinite(Number(alt)) ? Number(alt) : null,
    };
  }

  function haversineKm(lat1, lon1, lat2, lon2) {
    const R = 6371.0088;
    const toRad = Math.PI / 180;
    const dLat = (lat2 - lat1) * toRad;
    const dLon = (lon2 - lon1) * toRad;
    const a =
      Math.sin(dLat / 2) * Math.sin(dLat / 2) +
      Math.cos(lat1 * toRad) *
        Math.cos(lat2 * toRad) *
        Math.sin(dLon / 2) *
        Math.sin(dLon / 2);
    return 2 * R * Math.atan2(Math.sqrt(a), Math.sqrt(Math.max(0, 1 - a)));
  }

  function initialBearingDeg(lat1, lon1, lat2, lon2) {
    const toRad = Math.PI / 180;
    const p1 = lat1 * toRad;
    const p2 = lat2 * toRad;
    const dLon = (lon2 - lon1) * toRad;
    const y = Math.sin(dLon) * Math.cos(p2);
    const x =
      Math.cos(p1) * Math.sin(p2) -
      Math.sin(p1) * Math.cos(p2) * Math.cos(dLon);
    return ((Math.atan2(y, x) * 180) / Math.PI + 360) % 360;
  }

  function bearingToCompass(deg) {
    const dirs = ["N", "NE", "E", "SE", "S", "SW", "W", "NW"];
    const idx = Math.round(((Number(deg) % 360) + 360) % 360 / 45) % 8;
    return dirs[idx];
  }

  function niceRadarScaleKm(maxDistKm) {
    const target = Math.max(1, Number(maxDistKm) * 1.15);
    const steps = [1.5, 3, 6, 9, 12, 15, 30, 45, 60, 90, 150, 300, 450, 600, 900, 1500, 3000, 6000, 15000, 21000];
    for (const s of steps) {
      if (target <= s) return s;
    }
    return Math.ceil(target / 3000) * 3000;
  }

  function isImageFile(file) {
    if (!file) return false;
    if (typeof file.type === "string" && file.type.startsWith("image/")) {
      return true;
    }
    return /\.(png|jpe?g|webp|gif|bmp)$/i.test(String(file.name || ""));
  }

  function stripLoopPrefix(text) {
    return String(text || "").replace(/^\[hl:[0-9a-fA-F]{8}:\d+\]\s*/, "");
  }

  function parseLoopHop(env) {
    const tag = String(env.loop_tag || "").trim();
    const m = tag.match(/^hl:([0-9a-fA-F]{8}):(\d+)$/);
    if (m) return { origin: m[1], hop: Number(m[2]) };
    const m2 = String(env.text || "").match(/^\[hl:([0-9a-fA-F]{8}):(\d+)\]/);
    if (m2) return { origin: m2[1], hop: Number(m2[2]) };
    return { origin: "", hop: 0 };
  }

  function normalizeCaps(caps) {
    const c = caps || {};
    const kinds = Array.isArray(c.kinds) ? c.kinds.map((k) => String(k).toLowerCase()) : [];
    const modes = Array.isArray(c.modes) ? c.modes.map((m) => String(m)) : [];
    return {
      kinds,
      modes,
      max_text_bytes: c.max_text_bytes ?? null,
      max_file_bytes: c.max_file_bytes ?? null,
      max_audio_s: c.max_audio_s ?? null,
      max_image_dims: Array.isArray(c.max_image_dims) ? c.max_image_dims : null,
      supports_ack: Boolean(c.supports_ack),
      supports_store_forward: Boolean(c.supports_store_forward),
      supports_broadcast: c.supports_broadcast !== false,
      supports_direct: c.supports_direct !== false,
      supports_encryption: Boolean(c.supports_encryption),
      encryption_active: Boolean(c.encryption_active),
      regulatory_domain: String(c.regulatory_domain || "unknown").toLowerCase(),
      half_duplex_rf: c.half_duplex_rf !== false,
      radio_group: String(c.radio_group || "independent"),
    };
  }

  function isSandboxLossActive() {
    if (!state.sandbox) return false;
    const imp = state.impairments || {};
    const snrLow =
      imp.snr_db !== null &&
      imp.snr_db !== undefined &&
      Number.isFinite(Number(imp.snr_db)) &&
      Number(imp.snr_db) < 12;
    const fadeOn = Number(imp.fade_depth_db || 0) > 0;
    const dropOn = Number(imp.drop_pct || 0) > 0;
    return snrLow || fadeOn || dropOn;
  }

  function resolveVoiceLink() {
    const selected = getSelectedComposerLink();
    if (selected && selected.capabilities.kinds.includes("voice")) {
      return selected;
    }
    const isUp = (l) => {
      const s = String(l.status || "").toLowerCase();
      return s === "connected" || s === "active" || s === "ready";
    };
    const voiceLinks = state.links.filter((l) => l.capabilities.kinds.includes("voice"));
    if (!voiceLinks.length) return null;
    const preferredKinds = ["crowcall", "lxmf"];
    const upPreferred = voiceLinks.find(
      (l) => preferredKinds.includes(String(l.link_kind || "").toLowerCase()) && isUp(l)
    );
    if (upPreferred) return upPreferred;
    const anyPreferred = voiceLinks.find((l) =>
      preferredKinds.includes(String(l.link_kind || "").toLowerCase())
    );
    if (anyPreferred) return anyPreferred;
    return voiceLinks.find(isUp) || voiceLinks[0];
  }

  // ---------------------------------------------------------------------------
  // Theme Persistence
  // ---------------------------------------------------------------------------
  function applyTheme(themeId) {
    const found = THEMES.find((t) => t.id === themeId) || THEMES[0];
    if (found.id === "dusk") {
      document.body.removeAttribute("data-theme");
    } else {
      document.body.setAttribute("data-theme", found.id);
    }
    $("themeBtn").textContent = found.label;
    rebuildWaterfallPalette();
    try {
      localStorage.setItem(THEME_STORAGE_KEY, found.id);
    } catch (_err) {
      // Ignore storage errors in restricted contexts.
    }
  }

  function cycleTheme() {
    const cur = document.body.getAttribute("data-theme") || "dusk";
    const idx = THEMES.findIndex((t) => t.id === cur);
    const next = THEMES[(idx + 1) % THEMES.length];
    applyTheme(next.id);
  }

  function toggleDrawer(forceOpen) {
    const drawer = $("drawer");
    const layout = $("layout");
    const btn = $("toggleDrawerBtn");
    const nextOpen = typeof forceOpen === "boolean" ? forceOpen : drawer.hidden;
    drawer.hidden = !nextOpen;
    layout.classList.toggle("drawer-open", nextOpen);
    btn.classList.toggle("active", nextOpen);
    btn.setAttribute("aria-expanded", nextOpen ? "true" : "false");
  }

  // ---------------------------------------------------------------------------
  // Fetch + Auth + CSRF
  // ---------------------------------------------------------------------------
  class AuthRequiredError extends Error {
    constructor() {
      super("Authentication required");
    }
  }

  function showAuthModal(msg) {
    state.authRequired = true;
    closeSse();
    const dlg = $("authDialog");
    const errEl = $("authError");
    if (msg) {
      errEl.textContent = msg;
      errEl.hidden = false;
    } else {
      errEl.textContent = "";
      errEl.hidden = true;
    }
    if (!dlg.open) {
      dlg.showModal();
    }
    $("authTokenInput").focus();
  }

  async function apiFetch(path, options) {
    const opts = Object.assign({ credentials: "same-origin" }, options || {});
    const method = String(opts.method || "GET").toUpperCase();
    const headers = new Headers(opts.headers || {});
    if (method !== "GET" && method !== "HEAD" && method !== "OPTIONS") {
      headers.set("X-Howlink-Request", "1");
    }
    if (opts.json !== undefined) {
      headers.set("Content-Type", "application/json");
      opts.body = JSON.stringify(opts.json);
      delete opts.json;
    }
    opts.headers = headers;

    const url = /^https?:\/\//i.test(path) ? path : api(path);
    const res = await fetch(url, opts);
    if (res.status === 401) {
      showAuthModal();
      throw new AuthRequiredError();
    }
    const ct = res.headers.get("content-type") || "";
    let data = null;
    if (ct.includes("application/json")) {
      data = await res.json().catch(() => null);
    } else {
      const txt = await res.text().catch(() => "");
      data = txt ? { detail: txt } : null;
    }
    if (!res.ok) {
      const errMsg =
        (data && (data.error || data.message || data.detail)) ||
        `HTTP ${res.status}`;
      const err = new Error(errMsg);
      err.status = res.status;
      err.data = data;
      throw err;
    }
    return data;
  }

  // ---------------------------------------------------------------------------
  // State Ingestion & Reconciliation
  // ---------------------------------------------------------------------------
  function ingestLinks(rawLinks) {
    let arr = [];
    if (Array.isArray(rawLinks)) {
      arr = rawLinks;
    } else if (rawLinks && typeof rawLinks === "object") {
      arr = Object.entries(rawLinks).map(([id, v]) =>
        Object.assign({ link_id: id }, v)
      );
    }
    state.links = arr.map((item) => {
      const id = item.link_id || item.id || "";
      return Object.assign({}, item, {
        link_id: id,
        link_kind: item.link_kind || item.kind || item.adapter || "",
        status: item.status || "unknown",
        mode: item.mode || (item.meta && item.meta.mode) || "",
        capabilities: normalizeCaps(item.capabilities),
      });
    });
    state.linksById = new Map(state.links.map((l) => [l.link_id, l]));
  }

  function ingestProfiles(rawProfiles) {
    if (Array.isArray(rawProfiles)) {
      state.profiles = rawProfiles;
    } else if (rawProfiles && typeof rawProfiles === "object") {
      state.profiles = Object.entries(rawProfiles).map(([id, v]) =>
        Object.assign({ id }, v)
      );
    } else {
      state.profiles = [];
    }
  }

  function ingestRigs(rawRigs, singleRig) {
    if (Array.isArray(rawRigs)) {
      const map = {};
      for (const r of rawRigs) {
        const key = r.rig_group || (r.rig_state && r.rig_state.rig_group) || "rig0";
        map[key] = r;
      }
      state.rigs = map;
    } else if (rawRigs && typeof rawRigs === "object") {
      state.rigs = rawRigs;
    } else if (singleRig && typeof singleRig === "object") {
      const key =
        singleRig.rig_group ||
        (singleRig.rig_state && singleRig.rig_state.rig_group) ||
        "rig0";
      state.rigs = { [key]: singleRig };
    }
  }

  function ingestContacts(rawContacts) {
    state.contacts = Array.isArray(rawContacts) ? rawContacts : [];
    state.contactsById = new Map(state.contacts.map((c) => [c.id, c]));
  }

  function ingestEnvelopes(rawList) {
    const arr = Array.isArray(rawList) ? rawList : [];
    state.envelopesById.clear();
    for (const env of arr) {
      if (env && env.id) {
        state.envelopesById.set(env.id, env);
      }
    }
    rebuildSortedEnvelopes();
  }

  function upsertEnvelope(env) {
    if (!env || !env.id) return;
    state.envelopesById.set(env.id, env);
    rebuildSortedEnvelopes();
  }

  function rebuildSortedEnvelopes() {
    state.envelopes = Array.from(state.envelopesById.values()).sort((a, b) => {
      const dt = (Number(a.ts) || 0) - (Number(b.ts) || 0);
      if (dt !== 0) return dt;
      return String(a.id).localeCompare(String(b.id));
    });
  }

  function notePeerFromEnvelope(env) {
    if (!env || String(env.direction || "").toLowerCase() !== "rx") return;
    const addr = String(env.sender || "").trim();
    if (!addr) return;
    const own = ownStationCall().toUpperCase();
    const ownBase = String((state.station && state.station.callsign) || "").toUpperCase();
    if (addr.toUpperCase() === own || addr.toUpperCase() === ownBase) return;
    const ts = Number(env.ts) || Date.now() / 1000;
    const snr = env.rf_meta && env.rf_meta.snr_db != null ? env.rf_meta.snr_db : null;
    const existing = state.peers.find(
      (p) =>
        String(p.address || "").toUpperCase() === addr.toUpperCase() &&
        (!env.link_id || p.link_id === env.link_id)
    );
    if (existing) {
      if (ts >= (Number(existing.last_seen) || 0)) {
        existing.last_seen = ts;
      }
      if (snr !== null) {
        existing.snr_db = snr;
      }
    } else {
      state.peers.push({
        link_id: env.link_id || "",
        address: addr,
        display_name: addr,
        last_seen: ts,
        snr_db: snr,
      });
    }
    state.peers.sort((a, b) => (Number(b.last_seen) || 0) - (Number(a.last_seen) || 0));
  }

  async function loadState() {
    const [data, msgRes] = await Promise.all([
      apiFetch("/api/state"),
      apiFetch("/api/messages?limit=200"),
    ]);
    if (!data || typeof data !== "object") return;

    if (data.station) {
      state.station = Object.assign({}, state.station, data.station);
    }
    state.sandbox = Boolean(data.sandbox);
    if (data.impairments) {
      state.impairments = Object.assign({}, state.impairments, data.impairments);
    }
    ingestProfiles(data.profiles || data.rig_profiles || data.presets);
    ingestRigs(data.rigs, data.rig);
    ingestLinks(data.links || data.link_states);
    ingestContacts(data.contacts);
    if (Array.isArray(msgRes && msgRes.messages)) {
      ingestEnvelopes(msgRes.messages);
    } else if (Array.isArray(data.envelopes || data.messages)) {
      ingestEnvelopes(data.envelopes || data.messages);
    }
    state.peers = Array.isArray(data.peers) ? data.peers : [];
    if (Array.isArray(data.relay_audit)) {
      state.relayAudit = data.relay_audit;
    }

    renderAll();
  }

  // ---------------------------------------------------------------------------
  // Rendering: Single-Row Header, Peers Bar & Spec Readout
  // ---------------------------------------------------------------------------
  function getPrimaryRig() {
    const keys = Object.keys(state.rigs);
    if (!keys.length) return null;
    return state.rigs.rig0 || state.rigs[keys[0]];
  }

  function renderSpec() {
    const specEl = $("spec");
    if (!specEl) return;
    const st = state.station || {};
    const grid = st.grid ? st.grid : "";
    const linkCount = state.links.length;
    const modeTag = state.sandbox ? "sandbox" : "live";
    const line1Parts = [grid, `${linkCount} link${linkCount === 1 ? "" : "s"}`, modeTag].filter(Boolean);

    const rig = getPrimaryRig();
    const rs = (rig && rig.rig_state) || rig || {};
    const owner = (rig && rig.active_adapter_id) || rs.owner_id || rs.state || "idle";
    const heard = state.peers.length;
    const line2 = `${owner} · ${heard} heard`;

    clearNode(specEl);
    specEl.append(
      document.createTextNode(line1Parts.join(" · ")),
      document.createElement("br"),
      document.createTextNode(line2)
    );
  }

  function renderTopBar() {
    const call = ownStationCall();
    $("stationCallsign").textContent = call;
    if (!document.hidden) {
      document.title = `howlink · ${call}`;
    }

    const ssePill = $("sseStatus");
    const sseDot = $("sseDot");
    const sseText = $("sseStatusText");
    if (state.sseConnected) {
      ssePill.className = "pill live";
      sseDot.className = "dot ok";
      sseText.textContent = "LIVE";
    } else {
      ssePill.className = "pill reconnecting";
      sseDot.className = "dot warn";
      sseText.textContent = "RECONNECTING";
    }

    const lossActive = isSandboxLossActive();
    $("simWarnBtn").hidden = !lossActive;
    $("toggleDrawerBtn").classList.toggle("impair-alert", lossActive);

    $("sandboxCard").hidden = !state.sandbox;

    renderRigControls();
    renderSpec();
    renderSandboxImpairments();
  }

  function renderRigControls() {
    const rig = getPrimaryRig();
    const rs = (rig && rig.rig_state) || rig || {};
    const activeProfileId =
      (rig && rig.active_profile_id) || rs.profile_id || "";

    const sel = $("rigProfileSelect");
    const prevVal = sel.value;
    clearNode(sel);
    sel.appendChild(el("option", { value: "", textContent: "-- Select Profile --" }));
    for (const p of state.profiles) {
      const freqStr = p.freq_hz ? ` (${formatFreqHz(p.freq_hz)} ${p.mode || ""})` : "";
      sel.appendChild(
        el("option", {
          value: p.id,
          textContent: `${p.label || p.name || p.id}${freqStr}`,
        })
      );
    }
    sel.value = activeProfileId || (state.profiles.some((p) => p.id === prevVal) ? prevVal : "");

    const freqText = formatFreqHz(rs.freq_hz);
    const modeText = rs.mode || "--";
    const isTx = Boolean(rs.ptt || rs.state === "tx");
    const pttText = isTx ? "TX" : "RX";
    const sMeter = rs.s_meter || (rs.strength_db != null ? `${Number(rs.strength_db).toFixed(0)} dB` : "S0");
    const owner = (rig && rig.active_adapter_id) || rs.owner_id || rs.state || "idle";

    // Header VFO pill
    $("vfoFreq").textContent = freqText;
    $("vfoMode").textContent = modeText;
    const pttEl = $("vfoPtt");
    pttEl.textContent = pttText;
    pttEl.classList.toggle("tx", isTx);
    $("vfoSMeter").textContent = sMeter;

    // Drawer VFO readout
    $("drawerVfoFreq").textContent = freqText;
    $("drawerVfoMode").textContent = modeText;
    const dPttEl = $("drawerVfoPtt");
    dPttEl.textContent = pttText;
    dPttEl.classList.toggle("tx", isTx);
    $("drawerVfoSMeter").textContent = sMeter;
    $("drawerVfoOwner").textContent = `owner: ${owner}`;

    // Track rig changes for Ether Log
    const sig = `${activeProfileId}|${rs.freq_hz || ""}|${modeText}|${owner}`;
    if (lastRigSignature && sig !== lastRigSignature) {
      logEther("sys", `rig: ${freqText} ${modeText} owner=${owner}${activeProfileId ? " profile=" + activeProfileId : ""}`);
    }
    lastRigSignature = sig;
  }

  function linkDotClass(link) {
    const s = String(link.status || "").toLowerCase();
    if (s === "connected" || s === "active" || s === "ready") return "ok";
    if (s === "degraded" || s === "parked" || s === "busy" || s === "connecting") return "warn";
    if (s === "error" || s === "failed" || s === "stopped") return "err";
    return "";
  }

  function hasActiveFilter() {
    return Boolean(state.filterLinkId || state.filterContactId || state.filterPeer);
  }

  function clearAllFilters() {
    state.filterLinkId = null;
    state.filterContactId = null;
    state.filterPeer = null;
    renderPeersBar();
    renderContactBook();
    renderTimeline();
  }

  function renderLinkBusPills() {
    const box = $("linkBusPills");
    clearNode(box);
    if (!state.links.length) {
      box.appendChild(el("span", { className: "empty", textContent: "No links configured" }));
      return;
    }
    for (const link of state.links) {
      const caps = link.capabilities;
      const isActive = state.filterLinkId === link.link_id;
      const pill = el(
        "button",
        {
          type: "button",
          className: `link-pill${isActive ? " active-filter" : ""}`,
          title: `${link.link_id} (${link.link_kind}) - ${link.status}${link.detail ? ": " + link.detail : ""}`,
          on: {
            click: () => {
              state.filterLinkId = state.filterLinkId === link.link_id ? null : link.link_id;
              state.filterContactId = null;
              state.filterPeer = null;
              if (state.filterLinkId) {
                $("compLink").value = state.filterLinkId;
                onComposerLinkChange();
              }
              renderPeersBar();
              renderContactBook();
              renderTimeline();
            },
          },
        },
        el("span", { className: `dot ${linkDotClass(link)}` }),
        el("span", { textContent: link.link_id }),
        el("span", { className: "badge-mini", textContent: link.status })
      );
      if (caps.encryption_active) {
        pill.appendChild(el("span", { className: "badge-mini enc", textContent: "ENC" }));
      } else if (caps.regulatory_domain === "amateur_part97") {
        pill.appendChild(el("span", { className: "badge-mini p97", textContent: "P97" }));
      }
      box.appendChild(pill);
    }
  }

  function renderPeersList() {
    const box = $("peers");
    clearNode(box);
    if (!state.peers.length) {
      box.appendChild(el("span", { className: "empty", textContent: "Listening for stations..." }));
      return;
    }
    const nowSec = Date.now() / 1000;
    for (const p of state.peers.slice(0, 20)) {
      const addr = String(p.address || p.display_name || "").trim();
      const label = String(p.display_name || p.address || "?").trim();
      if (!addr && !label) continue;
      const lastSeen = Number(p.last_seen) || 0;
      const stale = lastSeen > 0 && nowSec - lastSeen > 180;
      const snr = p.snr_db ?? (p.meta && p.meta.snr_db);
      const snrTxt = snr !== null && snr !== undefined ? ` · ${snr} dB` : "";
      const ageTxt = lastSeen > 0 ? ` · ${formatRelativeAge(lastSeen)}` : "";
      const filterKey = addr || label;
      const isActive =
        state.filterPeer && state.filterPeer.toUpperCase() === filterKey.toUpperCase();

      box.appendChild(
        el("button", {
          type: "button",
          className: `peer-pill${stale ? " stale" : ""}${isActive ? " active-filter" : ""}`,
          title: `${label}${p.link_id ? " via " + p.link_id : ""} — click to filter traffic`,
          textContent: `${label}${snrTxt}${ageTxt}`,
          on: {
            click: () => {
              state.filterPeer = isActive ? null : filterKey;
              state.filterLinkId = null;
              state.filterContactId = null;
              renderPeersBar();
              renderContactBook();
              renderTimeline();
            },
          },
        })
      );
    }
  }

  function renderPeersBar() {
    renderLinkBusPills();
    renderPeersList();
    $("clearFilterBtn").hidden = !hasActiveFilter();

    let scopeLabel = "All Traffic";
    if (state.filterLinkId) {
      scopeLabel = `Link: ${state.filterLinkId}`;
    } else if (state.filterContactId) {
      const c = state.contactsById.get(state.filterContactId);
      scopeLabel = `Contact: ${c ? c.display_name : state.filterContactId}`;
    } else if (state.filterPeer) {
      scopeLabel = `Station: ${state.filterPeer}`;
    }
    $("timelineScopeLabel").textContent = scopeLabel;
    renderSpec();
  }

  function renderSandboxImpairments() {
    const imp = state.impairments || {};
    if (imp.snr_db !== undefined && imp.snr_db !== null) {
      $("impSnr").value = String(imp.snr_db);
      $("impSnrVal").textContent = `${imp.snr_db} dB`;
    }
    if (imp.fade_depth_db !== undefined) {
      $("impFadeDepth").value = String(imp.fade_depth_db);
      $("impFadeDepthVal").textContent = `${imp.fade_depth_db} dB`;
    }
    if (imp.fade_hz !== undefined && imp.fade_hz !== null) {
      $("impFadeRate").value = String(imp.fade_hz);
      $("impFadeRateVal").textContent = `${Number(imp.fade_hz).toFixed(1)} Hz`;
    }
    if (imp.drop_pct !== undefined) {
      $("impDropPct").value = String(imp.drop_pct);
      $("impDropPctVal").textContent = `${imp.drop_pct}%`;
    }
  }

  // ---------------------------------------------------------------------------
  // Live 64-bin RF Waterfall Canvas
  // ---------------------------------------------------------------------------
  function parseCssColor(raw, fallback) {
    const s = String(raw || "").trim();
    const hex6 = s.match(/^#([0-9a-f]{6})$/i);
    if (hex6) {
      const v = parseInt(hex6[1], 16);
      return [(v >> 16) & 255, (v >> 8) & 255, v & 255];
    }
    const hex3 = s.match(/^#([0-9a-f]{3})$/i);
    if (hex3) {
      const h = hex3[1];
      return [
        parseInt(h[0] + h[0], 16),
        parseInt(h[1] + h[1], 16),
        parseInt(h[2] + h[2], 16),
      ];
    }
    const rgb = s.match(/^rgba?\(\s*(\d+)[,\s]+(\d+)[,\s]+(\d+)/i);
    if (rgb) {
      return [
        Math.min(255, Number(rgb[1])),
        Math.min(255, Number(rgb[2])),
        Math.min(255, Number(rgb[3])),
      ];
    }
    return fallback;
  }

  function rebuildWaterfallPalette() {
    const cs = getComputedStyle(document.body);
    const c0 = parseCssColor(cs.getPropertyValue("--chassis"), [22, 30, 39]);
    const c1 = parseCssColor(cs.getPropertyValue("--patina"), [111, 154, 141]);
    const c2 = parseCssColor(cs.getPropertyValue("--phosphor"), [255, 181, 71]);
    const c3 = parseCssColor(cs.getPropertyValue("--alarm"), [212, 86, 63]);

    const lut = new Uint8ClampedArray(256 * 3);
    for (let i = 0; i < 256; i++) {
      const t = i / 255;
      let a;
      let b;
      let u;
      if (t < 0.35) {
        a = c0;
        b = c1;
        u = t / 0.35;
      } else if (t < 0.72) {
        a = c1;
        b = c2;
        u = (t - 0.35) / 0.37;
      } else {
        a = c2;
        b = c3;
        u = (t - 0.72) / 0.28;
      }
      lut[i * 3] = Math.round(a[0] + (b[0] - a[0]) * u);
      lut[i * 3 + 1] = Math.round(a[1] + (b[1] - a[1]) * u);
      lut[i * 3 + 2] = Math.round(a[2] + (b[2] - a[2]) * u);
    }
    waterfallLut = lut;

    const canvas = $("waterfallCanvas");
    if (canvas && !state.waterfallHasData) {
      const ctx = canvas.getContext("2d");
      if (ctx) {
        ctx.fillStyle = `rgb(${c0[0]}, ${c0[1]}, ${c0[2]})`;
        ctx.fillRect(0, 0, canvas.width, canvas.height);
      }
    }
  }

  function handleAudioSpectrum(ev) {
    if (!ev || typeof ev.bins_b64 !== "string" || !ev.bins_b64.length) return;
    const canvas = $("waterfallCanvas");
    if (!canvas) return;
    const ctx = canvas.getContext("2d");
    if (!ctx) return;

    let binStr;
    try {
      binStr = atob(ev.bins_b64);
    } catch (_err) {
      return;
    }
    const binLen = binStr.length;
    if (!binLen) return;

    if (!waterfallLut) {
      rebuildWaterfallPalette();
    }

    const bins = new Uint8Array(binLen);
    let maxVal = 0;
    let maxIdx = 0;
    for (let i = 0; i < binLen; i++) {
      const v = binStr.charCodeAt(i) & 255;
      bins[i] = v;
      if (v > maxVal) {
        maxVal = v;
        maxIdx = i;
      }
    }

    const w = canvas.width;
    const h = canvas.height;
    const shift = 2;
    if (h > shift) {
      const prev = ctx.getImageData(0, 0, w, h - shift);
      ctx.putImageData(prev, 0, shift);
    }

    const band = ctx.createImageData(w, shift);
    const dst = band.data;
    const lut = waterfallLut;
    for (let x = 0; x < w; x++) {
      const bi = Math.min(binLen - 1, Math.floor((x * binLen) / w));
      const v = bins[bi];
      const li = v * 3;
      const r = lut[li];
      const g = lut[li + 1];
      const b = lut[li + 2];
      const o0 = x * 4;
      const o1 = (w + x) * 4;
      dst[o0] = r;
      dst[o0 + 1] = g;
      dst[o0 + 2] = b;
      dst[o0 + 3] = 255;
      dst[o1] = r;
      dst[o1 + 1] = g;
      dst[o1 + 2] = b;
      dst[o1 + 3] = 255;
    }
    ctx.putImageData(band, 0, 0);
    state.waterfallHasData = true;

    const fMinRaw = Number(ev.min_hz ?? ev.freq_min_hz ?? ev.f_min_hz ?? 300);
    const fMaxRaw = Number(ev.max_hz ?? ev.freq_max_hz ?? ev.f_max_hz ?? 3000);
    const fMin = Number.isFinite(fMinRaw) ? fMinRaw : 300;
    const fMax = Number.isFinite(fMaxRaw) && fMaxRaw > fMin ? fMaxRaw : 3000;

    const hasEvPeakHz = ev.peak_hz !== null && ev.peak_hz !== undefined && Number.isFinite(Number(ev.peak_hz));
    const peakHz = hasEvPeakHz
      ? Number(ev.peak_hz)
      : maxVal > 0
        ? fMin + ((maxIdx + 0.5) / binLen) * (fMax - fMin)
        : 0;

    const evDbRaw = ev.rms_db ?? ev.peak_dbfs ?? ev.peak_db ?? ev.dbfs;
    const peakDb =
      evDbRaw !== null && evDbRaw !== undefined && Number.isFinite(Number(evDbRaw))
        ? Number(evDbRaw)
        : (maxVal / 255) * 80 - 80;

    const hzEl = $("wfPeakHz");
    const dbEl = $("wfPeakDb");
    const srcEl = $("wfSource");
    if (hzEl) hzEl.textContent = peakHz > 0 ? `${Math.round(peakHz)} Hz` : "--- Hz";
    if (dbEl) dbEl.textContent = `${peakDb.toFixed(1)} dBFS`;
    if (srcEl) {
      const label = ev.rig_group || ev.link_id || "live";
      srcEl.textContent = `${binLen}-bin · ${label}`;
    }
  }

  // ---------------------------------------------------------------------------
  // Dropdown Population & Voice Link Indicator
  // ---------------------------------------------------------------------------
  function populateLinkDropdowns() {
    const linkSelects = [$("cePreferredLink"), $("ceLinkId"), $("compLink"), $("fwdLink")];
    for (const sel of linkSelects) {
      const prev = sel.value;
      clearNode(sel);
      if (sel.id === "cePreferredLink" || sel.id === "ceLinkId") {
        sel.appendChild(el("option", { value: "", textContent: "(any / none)" }));
      }
      for (const link of state.links) {
        sel.appendChild(
          el("option", {
            value: link.link_id,
            textContent: `${link.link_id} (${link.link_kind})`,
          })
        );
      }
      if (prev && Array.from(sel.options).some((o) => o.value === prev)) {
        sel.value = prev;
      }
    }
  }

  function populateContactDropdowns() {
    for (const sel of [$("compContact"), $("fwdContact")]) {
      const prev = sel.value;
      clearNode(sel);
      sel.appendChild(
        el("option", { value: "", textContent: "Broadcast / Direct Address" })
      );
      for (const c of state.contacts) {
        const label = c.callsign
          ? `${c.display_name} (${c.callsign})`
          : c.display_name;
        sel.appendChild(el("option", { value: c.id, textContent: label }));
      }
      if (prev && state.contactsById.has(prev)) {
        sel.value = prev;
      }
    }
  }

  function updateVoiceLinkStatus() {
    const vLink = resolveVoiceLink();
    const badge = $("voiceLinkBadge");
    const recBtn = $("rec");
    if (vLink) {
      badge.textContent = `via ${vLink.link_id} (${vLink.link_kind})`;
      recBtn.disabled = false;
    } else {
      badge.textContent = "no voice link";
      recBtn.disabled = true;
      if (!pttRecorder || pttRecorder.state !== "recording") {
        $("pttNote").textContent = "No voice-capable link (crowcall / lxmf) configured.";
      }
    }
  }

  // ---------------------------------------------------------------------------
  // Rendering: Offline Tactical Bearing & Range Radar (Pure SVG)
  // ---------------------------------------------------------------------------
  function collectRadarTargets() {
    const byKey = new Map();
    const ownCall = String((state.station && state.station.callsign) || "")
      .trim()
      .toUpperCase();

    const consider = (keyRaw, entry) => {
      const key = String(keyRaw || "").trim().toUpperCase();
      if (!key) return;
      if (!Number.isFinite(entry.lat) || !Number.isFinite(entry.lon)) return;
      if (entry.lat < -90 || entry.lat > 90 || entry.lon < -180 || entry.lon > 180) {
        return;
      }
      const prev = byKey.get(key);
      if (!prev || entry.ts >= prev.ts) {
        byKey.set(key, Object.assign({ key }, entry));
      }
    };

    for (const p of state.peers) {
      if (!p || p.lat === null || p.lat === undefined || p.lon === null || p.lon === undefined) {
        continue;
      }
      const lat = Number(p.lat);
      const lon = Number(p.lon);
      const addr = String(p.address || p.display_name || "").trim();
      const label = String(p.display_name || p.address || "?").trim();
      consider(addr || label, {
        label,
        lat,
        lon,
        ts: Number(p.last_seen) || 0,
        linkId: p.link_id || "",
        source: "peer",
      });
    }

    for (const env of state.envelopes) {
      if (!env || String(env.direction || "").toLowerCase() === "tx") continue;
      const pos = extractPosition(env);
      if (!pos) continue;
      const contact = env.contact_id ? state.contactsById.get(env.contact_id) : null;
      const sender = String(env.sender || "").trim();
      const label = contact
        ? contact.callsign || contact.display_name
        : sender || "unknown";
      consider(sender || label, {
        label,
        lat: pos.lat,
        lon: pos.lon,
        ts: Number(env.ts) || 0,
        linkId: env.link_id || "",
        source: "env",
      });
    }

    let qth = null;
    let qthMode = "station";
    const stLat = state.station && state.station.latitude;
    const stLon = state.station && state.station.longitude;
    if (
      stLat !== null &&
      stLat !== undefined &&
      stLon !== null &&
      stLon !== undefined &&
      Number.isFinite(Number(stLat)) &&
      Number.isFinite(Number(stLon))
    ) {
      qth = { lat: Number(stLat), lon: Number(stLon) };
    } else {
      for (let i = state.envelopes.length - 1; i >= 0; i--) {
        const env = state.envelopes[i];
        if (String(env.direction || "").toLowerCase() !== "tx") continue;
        const pos = extractPosition(env);
        if (pos) {
          qth = { lat: pos.lat, lon: pos.lon };
          qthMode = "tx";
          break;
        }
      }
    }

    const targets = Array.from(byKey.values());
    if (!qth && targets.length) {
      let sumLat = 0;
      let sumLon = 0;
      for (const t of targets) {
        sumLat += t.lat;
        sumLon += t.lon;
      }
      qth = { lat: sumLat / targets.length, lon: sumLon / targets.length };
      qthMode = "centroid";
    }

    const plotted = [];
    if (qth) {
      for (const t of targets) {
        const distKm = haversineKm(qth.lat, qth.lon, t.lat, t.lon);
        const keyBase = t.key.replace(/-\d+$/, "");
        if (qthMode === "station" && ownCall && keyBase === ownCall && distKm < 0.05) {
          continue;
        }
        const bearingDeg =
          distKm < 0.001 ? 0 : initialBearingDeg(qth.lat, qth.lon, t.lat, t.lon);
        plotted.push(
          Object.assign({}, t, {
            distKm,
            bearingDeg,
            grid: toMaidenhead6(t.lat, t.lon),
          })
        );
      }
    }

    return { qth, qthMode, targets: plotted };
  }

  function formatRadarTargetReadout(t) {
    const dir = bearingToCompass(t.bearingDeg);
    const linkPart = t.linkId ? ` · ${t.linkId}` : "";
    return `${t.label}: ${Math.round(t.bearingDeg)}\u00b0 ${dir} · ${t.distKm.toFixed(1)} km · ${t.grid}${linkPart}`;
  }

  function formatRingLabel(km) {
    return km >= 10 ? `${Math.round(km)}` : `${Number(km.toFixed(1))}`;
  }

  function renderRadar() {
    const wrap = $("radarPlotWrap");
    const rangeLabel = $("radarRangeLabel");
    const readout = $("radarReadout");
    if (!wrap || !rangeLabel || !readout) return;

    const { qth, qthMode, targets } = collectRadarTargets();
    const maxDist = targets.reduce((acc, t) => Math.max(acc, t.distKm), 0);
    const scaleKm = niceRadarScaleKm(maxDist);

    const cx = 120;
    const cy = 120;
    const R = 90;

    const svg = svgEl("svg", {
      className: "radar-svg",
      viewBox: "0 0 240 240",
      role: "img",
      "aria-label": "Tactical bearing and range radar plot",
    });

    for (let i = 1; i <= 3; i++) {
      const r = (R * i) / 3;
      svg.appendChild(
        svgEl("circle", {
          className: `radar-ring${i === 3 ? " radar-ring-outer" : ""}`,
          cx,
          cy,
          r: r.toFixed(2),
        })
      );
      svg.appendChild(
        svgEl("text", {
          className: "radar-ring-label",
          x: cx + 3,
          y: (cy - r + 9).toFixed(1),
          textContent: `${formatRingLabel((scaleKm * i) / 3)} km`,
        })
      );
    }

    svg.appendChild(svgEl("line", { className: "radar-axis", x1: cx, y1: cy - R, x2: cx, y2: cy + R }));
    svg.appendChild(svgEl("line", { className: "radar-axis", x1: cx - R, y1: cy, x2: cx + R, y2: cy }));

    const cardinals = [
      { label: "N", angle: -90 },
      { label: "E", angle: 0 },
      { label: "S", angle: 90 },
      { label: "W", angle: 180 },
    ];
    for (const c of cardinals) {
      const rad = (c.angle * Math.PI) / 180;
      const cos = Math.cos(rad);
      const sin = Math.sin(rad);
      svg.appendChild(
        svgEl("line", {
          className: "radar-tick",
          x1: (cx + cos * (R - 4)).toFixed(1),
          y1: (cy + sin * (R - 4)).toFixed(1),
          x2: (cx + cos * (R + 4)).toFixed(1),
          y2: (cy + sin * (R + 4)).toFixed(1),
        })
      );
      svg.appendChild(
        svgEl("text", {
          className: "radar-cardinal",
          x: (cx + cos * (R + 15)).toFixed(1),
          y: (cy + sin * (R + 15)).toFixed(1),
          textContent: c.label,
        })
      );
    }

    const qthText = qthMode === "centroid" ? "CTR" : "QTH";
    const qthTitle =
      qth && qthMode === "station"
        ? `QTH: ${qth.lat.toFixed(4)}, ${qth.lon.toFixed(4)} (${toMaidenhead6(qth.lat, qth.lon)})`
        : qth && qthMode === "tx"
          ? `Last TX pos: ${qth.lat.toFixed(4)}, ${qth.lon.toFixed(4)}`
          : qth && qthMode === "centroid"
            ? "No station QTH set; centered on target centroid"
            : "No station QTH configured";
    svg.appendChild(
      svgEl("circle", { className: "radar-qth", cx, cy, r: "4" }, svgEl("title", { textContent: qthTitle }))
    );
    svg.appendChild(
      svgEl("text", {
        className: "radar-qth-label",
        x: cx,
        y: cy + 13,
        textContent: qthText,
      })
    );

    const defaultReadout = () => {
      if (!targets.length) {
        return qth
          ? "No position fixes heard yet"
          : "No QTH coordinates or position fixes";
      }
      const sel = state.selectedRadarTargetKey
        ? targets.find((item) => item.key === state.selectedRadarTargetKey)
        : null;
      if (sel) {
        return formatRadarTargetReadout(sel);
      }
      const prefix = qthMode === "centroid" ? "Relative to centroid · " : "";
      return `${prefix}${targets.length} target${targets.length === 1 ? "" : "s"} · hover or click`;
    };

    for (const t of targets) {
      const rad = ((t.bearingDeg - 90) * Math.PI) / 180;
      const distPx = Math.min(1, t.distKm / scaleKm) * R;
      const px = cx + Math.cos(rad) * distPx;
      const py = cy + Math.sin(rad) * distPx;
      const alignEnd = px > cx + 46;
      const lx = alignEnd ? px - 6 : px + 6;
      const ly = py > cy + 68 ? py - 5 : py + 3;
      const shortLabel = t.label.length > 10 ? t.label.slice(0, 9) + "\u2026" : t.label;
      const isSelected = state.selectedRadarTargetKey === t.key;

      svg.appendChild(
        svgEl(
          "g",
          {
            className: `radar-target${isSelected ? " selected" : ""}`,
            tabindex: "0",
            role: "button",
            "aria-label": formatRadarTargetReadout(t),
            on: {
              mouseenter: () => {
                readout.textContent = formatRadarTargetReadout(t);
              },
              focus: () => {
                readout.textContent = formatRadarTargetReadout(t);
              },
              mouseleave: () => {
                readout.textContent = defaultReadout();
              },
              blur: () => {
                readout.textContent = defaultReadout();
              },
              click: () => {
                state.selectedRadarTargetKey =
                  state.selectedRadarTargetKey === t.key ? null : t.key;
                renderRadar();
              },
              keydown: (ev) => {
                if (ev.key === "Enter" || ev.key === " ") {
                  ev.preventDefault();
                  state.selectedRadarTargetKey =
                    state.selectedRadarTargetKey === t.key ? null : t.key;
                  renderRadar();
                }
              },
            },
          },
          svgEl("title", { textContent: formatRadarTargetReadout(t) }),
          svgEl("circle", { className: "radar-hit", cx: px.toFixed(1), cy: py.toFixed(1), r: "10" }),
          svgEl("circle", { className: "radar-dot", cx: px.toFixed(1), cy: py.toFixed(1), r: "3.8" }),
          svgEl("text", {
            className: "radar-target-label",
            x: lx.toFixed(1),
            y: ly.toFixed(1),
            "text-anchor": alignEnd ? "end" : "start",
            textContent: shortLabel,
          })
        )
      );
    }

    clearNode(wrap);
    wrap.appendChild(svg);

    if (!targets.length) {
      rangeLabel.textContent = qth ? `0 fixes · ${formatRingLabel(scaleKm)} km` : "No fixes";
    } else {
      rangeLabel.textContent = `${targets.length} fix${targets.length === 1 ? "" : "es"} · ${formatRingLabel(scaleKm)} km max`;
    }
    readout.textContent = defaultReadout();
  }

  // ---------------------------------------------------------------------------
  // Rendering: Contact Book
  // ---------------------------------------------------------------------------
  function renderContactBook() {
    const list = $("contactList");
    clearNode(list);
    if (!state.contacts.length) {
      list.appendChild(el("div", { className: "empty", textContent: "No contacts saved." }));
      return;
    }

    for (const c of state.contacts) {
      const isSelected = state.filterContactId === c.id;
      const epContainer = el("div", { className: "endpoint-list" });
      const endpoints = Array.isArray(c.endpoints) ? c.endpoints : [];
      if (!endpoints.length) {
        epContainer.appendChild(el("span", { className: "hint-inline", textContent: "No endpoints" }));
      } else {
        for (const ep of endpoints) {
          const uri = ep.uri || `${ep.scheme}:${ep.address}`;
          const linkNote = ep.link_id ? ` @${ep.link_id}` : "";
          epContainer.appendChild(
            el("span", {
              className: "ep-badge",
              textContent: `${uri}${linkNote}`,
              title: `${uri}${linkNote}`,
            })
          );
        }
      }

      const epScheme = el(
        "select",
        { "aria-label": "Endpoint scheme" },
        ...["crowcall", "aprs", "meshtastic", "lxmf", "js8call", "fldigi", "sstv", "pipe"].map(
          (s) => el("option", { value: s, textContent: s })
        )
      );
      const epAddr = el("input", { type: "text", placeholder: "Address (e.g. K1ABC or !a1b2c3d4)" });
      const epLinkSel = el(
        "select",
        { "aria-label": "Endpoint link" },
        el("option", { value: "", textContent: "(any link)" }),
        ...state.links.map((l) => el("option", { value: l.link_id, textContent: l.link_id }))
      );
      const epForm = el(
        "form",
        {
          className: "ep-inline-form",
          hidden: true,
          on: {
            submit: async (ev) => {
              ev.preventDefault();
              const address = epAddr.value.trim();
              if (!address) return;
              try {
                await apiFetch(`/api/contacts/${encodeURIComponent(c.id)}/endpoints`, {
                  method: "POST",
                  json: {
                    scheme: epScheme.value,
                    address,
                    link_id: epLinkSel.value || null,
                  },
                });
                epAddr.value = "";
                epForm.hidden = true;
                logEther("sys", `contact ${c.display_name}: added ${epScheme.value}:${address}`);
                await loadState();
              } catch (err) {
                setComposerFeedback(`Endpoint error: ${err.message}`, true);
              }
            },
          },
        },
        el("div", { className: "form-row-2" }, epScheme, epAddr),
        epLinkSel,
        el(
          "div",
          { className: "contact-actions" },
          el("button", { type: "submit", className: "small primary", textContent: "Add" }),
          el("button", {
            type: "button",
            className: "small",
            textContent: "Cancel",
            on: {
              click: () => {
                epForm.hidden = true;
              },
            },
          })
        )
      );

      list.appendChild(
        el(
          "div",
          { className: `contact-item${isSelected ? " selected" : ""}` },
          el(
            "div",
            { className: "contact-top" },
            el("span", { className: "contact-name", textContent: c.display_name }),
            c.callsign ? el("span", { className: "contact-call", textContent: c.callsign }) : null
          ),
          c.notes ? el("div", { className: "contact-notes", textContent: c.notes }) : null,
          epContainer,
          el(
            "div",
            { className: "contact-actions" },
            el("button", {
              type: "button",
              className: `small${isSelected ? " active" : ""}`,
              textContent: "Filter",
              on: {
                click: () => {
                  state.filterContactId = state.filterContactId === c.id ? null : c.id;
                  state.filterLinkId = null;
                  state.filterPeer = null;
                  renderPeersBar();
                  renderContactBook();
                  renderTimeline();
                },
              },
            }),
            el("button", {
              type: "button",
              className: "small primary",
              textContent: "Compose",
              on: {
                click: () => {
                  $("compContact").value = c.id;
                  onComposerContactChange();
                },
              },
            }),
            el("button", {
              type: "button",
              className: "small",
              textContent: "+ Endpoint",
              on: {
                click: () => {
                  epForm.hidden = !epForm.hidden;
                },
              },
            }),
            el("button", {
              type: "button",
              className: "small danger",
              textContent: "Delete",
              on: {
                click: async () => {
                  try {
                    await apiFetch(`/api/contacts/${encodeURIComponent(c.id)}`, {
                      method: "DELETE",
                    });
                    if (state.filterContactId === c.id) {
                      state.filterContactId = null;
                    }
                    logEther("sys", `contact deleted: ${c.display_name}`);
                    await loadState();
                  } catch (err) {
                    setComposerFeedback(`Delete failed: ${err.message}`, true);
                  }
                },
              },
            })
          ),
          epForm
        )
      );
    }
  }

  // ---------------------------------------------------------------------------
  // Rendering: Hero Traffic Feed & Live SSTV Canvas
  // ---------------------------------------------------------------------------
  function matchesScopeAndSearch(env) {
    if (state.filterLinkId && env.link_id !== state.filterLinkId) {
      return false;
    }
    if (state.filterContactId && env.contact_id !== state.filterContactId) {
      return false;
    }
    if (state.filterPeer) {
      const target = state.filterPeer.toUpperCase();
      const s = String(env.sender || "").toUpperCase();
      const r = String(env.recipient || "").toUpperCase();
      if (s !== target && r !== target) return false;
    }

    const q = state.searchQuery.trim().toLowerCase();
    if (q) {
      const contact = env.contact_id ? state.contactsById.get(env.contact_id) : null;
      const hay = [
        env.sender,
        env.recipient,
        env.link_id,
        env.link_kind,
        env.mode,
        env.kind,
        env.text,
        contact ? contact.display_name : "",
        contact ? contact.callsign : "",
      ]
        .join(" ")
        .toLowerCase();
      if (!hay.includes(q)) return false;
    }
    return true;
  }

  function buildWxCard(wx, env) {
    const cardBox = el("div", { className: "env-wx-card" });
    const head = el(
      "div",
      { className: "env-wx-head" },
      el("span", { className: "env-wx-badge", textContent: "WX TELEMETRY" })
    );

    const pos = extractPosition(env);
    if (pos) {
      head.appendChild(
        el("span", {
          textContent: `${pos.lat.toFixed(4)}, ${pos.lon.toFixed(4)} (${toMaidenhead6(pos.lat, pos.lon)})`,
        })
      );
    }
    if (wx && wx.timestamp) {
      head.appendChild(el("span", { textContent: `t:${wx.timestamp}` }));
    }
    cardBox.appendChild(head);

    if (wx && typeof wx === "object") {
      const grid = el("div", { className: "env-wx-grid" });

      const addMetric = (label, value, sub) => {
        const tile = el(
          "div",
          { className: "env-wx-metric" },
          el("span", { className: "env-wx-label", textContent: label }),
          el("span", { className: "env-wx-value", textContent: value })
        );
        if (sub) {
          tile.appendChild(el("span", { className: "env-wx-sub", textContent: sub }));
        }
        grid.appendChild(tile);
      };

      const hasTempC = wx.temp_c !== undefined && wx.temp_c !== null && Number.isFinite(Number(wx.temp_c));
      const hasTempF = wx.temp_f !== undefined && wx.temp_f !== null && Number.isFinite(Number(wx.temp_f));
      if (hasTempC || hasTempF) {
        const tempC = hasTempC ? Number(wx.temp_c) : ((Number(wx.temp_f) - 32) * 5) / 9;
        const tempF = hasTempF ? Number(wx.temp_f) : (Number(wx.temp_c) * 9) / 5 + 32;
        addMetric("Temp", `${tempC.toFixed(1)}\u00b0C / ${Math.round(tempF)}\u00b0F`, null);
      }

      const hasDir = wx.wind_dir_deg !== undefined && wx.wind_dir_deg !== null && Number.isFinite(Number(wx.wind_dir_deg));
      const hasSpd = wx.wind_speed_mph !== undefined && wx.wind_speed_mph !== null && Number.isFinite(Number(wx.wind_speed_mph));
      const hasGust = wx.wind_gust_mph !== undefined && wx.wind_gust_mph !== null && Number.isFinite(Number(wx.wind_gust_mph));
      if (hasDir || hasSpd || hasGust) {
        const dirPart = hasDir
          ? `${Math.round(Number(wx.wind_dir_deg))}\u00b0 ${bearingToCompass(Number(wx.wind_dir_deg))}`
          : "---";
        const spdPart = hasSpd ? `${Math.round(Number(wx.wind_speed_mph))} mph` : "-- mph";
        const gustSub = hasGust ? `Gust ${Math.round(Number(wx.wind_gust_mph))} mph` : null;
        addMetric("Wind", `${dirPart} / ${spdPart}`, gustSub);
      }

      if (wx.humidity_pct !== undefined && wx.humidity_pct !== null && Number.isFinite(Number(wx.humidity_pct))) {
        addMetric("Humidity", `${Math.round(Number(wx.humidity_pct))}%`, null);
      }

      if (wx.pressure_hpa !== undefined && wx.pressure_hpa !== null && Number.isFinite(Number(wx.pressure_hpa))) {
        addMetric("Pressure", `${Number(wx.pressure_hpa).toFixed(1)} hPa`, null);
      }

      const rainParts = [];
      if (wx.rain_1h_in !== undefined && wx.rain_1h_in !== null && Number.isFinite(Number(wx.rain_1h_in))) {
        rainParts.push(`1h ${Number(wx.rain_1h_in).toFixed(2)}in`);
      }
      if (wx.rain_24h_in !== undefined && wx.rain_24h_in !== null && Number.isFinite(Number(wx.rain_24h_in))) {
        rainParts.push(`24h ${Number(wx.rain_24h_in).toFixed(2)}in`);
      }
      if (wx.rain_midnight_in !== undefined && wx.rain_midnight_in !== null && Number.isFinite(Number(wx.rain_midnight_in))) {
        rainParts.push(`Mid ${Number(wx.rain_midnight_in).toFixed(2)}in`);
      }
      if (rainParts.length) {
        addMetric("Rain", rainParts[0], rainParts.slice(1).join(" · ") || null);
      }

      if (grid.childNodes.length) {
        cardBox.appendChild(grid);
      }
    }

    if (env.text) {
      cardBox.appendChild(el("div", { className: "env-wx-raw", textContent: env.text }));
    }
    return cardBox;
  }

  function renderEnvelopeCard(env) {
    const dir = String(env.direction || "rx").toLowerCase();
    const status = String(env.status || "rx").toLowerCase();
    const kind = String(env.kind || "text").toLowerCase();
    const contact = env.contact_id ? state.contactsById.get(env.contact_id) : null;
    const senderLabel =
      dir === "rx" && contact
        ? `${contact.display_name} (${env.sender})`
        : env.sender || "?";
    const recipLabel =
      dir === "tx" && contact
        ? `${contact.display_name} (${env.recipient})`
        : env.recipient || "broadcast";

    const card = el("article", {
      className: `env-card ${dir} ${status}${kind === "telemetry" ? " telemetry" : ""}`,
      dataset: { envId: env.id },
    });

    card.appendChild(
      el(
        "div",
        { className: "env-head" },
        el("span", { className: `dir-badge ${dir}`, textContent: dir.toUpperCase() }),
        el("span", { className: "env-who", textContent: senderLabel }),
        el("span", { className: "env-recip", textContent: `\u2192 ${recipLabel}` }),
        el("span", { className: "env-link-pill", textContent: env.link_id || "?" }),
        env.mode ? el("span", { className: "env-mode-pill", textContent: env.mode }) : null,
        el("span", { className: `env-status ${status}`, textContent: status }),
        el("span", {
          className: "env-time",
          textContent: formatTime(env.ts),
          title: new Date((Number(env.ts) || 0) * 1000).toISOString(),
        })
      )
    );

    const rf = env.rf_meta || {};
    const wxData =
      rf && rf.wx && typeof rf.wx === "object"
        ? rf.wx
        : kind === "telemetry" && env.raw_meta && env.raw_meta.wx && typeof env.raw_meta.wx === "object"
          ? env.raw_meta.wx
          : null;

    if (kind === "telemetry" || wxData) {
      card.appendChild(buildWxCard(wxData, env));
    } else if (kind === "voice") {
      if (env.artifact_id) {
        const inlineUrl = api(`/api/artifacts/${encodeURIComponent(env.artifact_id)}?inline=1`);
        const dlUrl = api(`/api/artifacts/${encodeURIComponent(env.artifact_id)}`);
        card.appendChild(
          el("audio", {
            className: "env-audio",
            controls: "controls",
            preload: "none",
            src: inlineUrl,
          })
        );
        card.appendChild(
          el(
            "div",
            { className: "env-file-box" },
            el("span", { textContent: env.text || "Voice clip" }),
            el("a", {
              className: "artifact-link",
              href: dlUrl,
              download: "",
              textContent: "Download WAV",
            })
          )
        );
      } else {
        card.appendChild(
          el("div", { className: "env-text", textContent: env.text || "(Voice clip unavailable)" })
        );
      }
    } else if (kind === "file") {
      const box = el("div", { className: "env-file-box" });
      box.appendChild(el("span", { textContent: env.text || "File attachment" }));
      if (env.artifact_id) {
        box.appendChild(
          el("a", {
            className: "artifact-link",
            href: api(`/api/artifacts/${encodeURIComponent(env.artifact_id)}`),
            download: "",
            textContent: "Download File",
          })
        );
      }
      card.appendChild(box);
    } else if (kind === "position") {
      const pos = extractPosition(env);
      if (pos) {
        const grid = toMaidenhead6(pos.lat, pos.lon);
        const coordText = `${pos.lat.toFixed(5)}, ${pos.lon.toFixed(5)}${
          pos.alt_m !== null ? ` (${pos.alt_m.toFixed(0)}m)` : ""
        }`;
        const copyBtn = el("button", {
          type: "button",
          className: "small",
          textContent: "Copy Coords",
          on: {
            click: async () => {
              try {
                await navigator.clipboard.writeText(`${pos.lat.toFixed(5)}, ${pos.lon.toFixed(5)} (${grid})`);
                copyBtn.textContent = "Copied";
                setTimeout(() => {
                  copyBtn.textContent = "Copy Coords";
                }, 1500);
              } catch (_err) {
                copyBtn.textContent = "Copy failed";
              }
            },
          },
        });
        card.appendChild(
          el(
            "div",
            { className: "env-pos-box" },
            el("span", { textContent: coordText }),
            el("span", { className: "env-pos-grid", textContent: grid }),
            copyBtn
          )
        );
      }
      if (env.text) {
        card.appendChild(el("div", { className: "env-text", textContent: env.text }));
      }
    } else if (kind === "image") {
      const sstvWrap = el("div", { className: "sstv-wrap" });
      const canvas = el("canvas", {
        className: "sstv-canvas",
        width: "160",
        height: "120",
      });
      sstvWrap.appendChild(canvas);
      if (env.artifact_id) {
        const imgUrl = api(`/api/artifacts/${encodeURIComponent(env.artifact_id)}?inline=1`);
        const dlUrl = api(`/api/artifacts/${encodeURIComponent(env.artifact_id)}`);
        const img = new Image();
        img.addEventListener("load", () => {
          canvas.width = img.naturalWidth || 160;
          canvas.height = img.naturalHeight || 120;
          const ctx = canvas.getContext("2d");
          if (ctx) {
            ctx.drawImage(img, 0, 0);
          }
        });
        img.src = imgUrl;
        sstvWrap.appendChild(
          el(
            "div",
            { className: "env-file-box" },
            el("span", { textContent: env.text || "Image / SSTV" }),
            el("a", {
              className: "artifact-link",
              href: dlUrl,
              download: "",
              textContent: "Download PNG",
            })
          )
        );
      } else if (env.text) {
        sstvWrap.appendChild(el("div", { className: "env-text", textContent: env.text }));
      }
      card.appendChild(sstvWrap);
    } else {
      card.appendChild(el("div", { className: "env-text", textContent: env.text || "" }));
    }

    const metaRow = el("div", { className: "env-meta-row" });
    if (rf.snr_db !== undefined && rf.snr_db !== null) {
      metaRow.appendChild(el("span", { textContent: `SNR ${rf.snr_db} dB` }));
    }
    if (rf.rssi_dbm !== undefined && rf.rssi_dbm !== null) {
      metaRow.appendChild(el("span", { textContent: `RSSI ${rf.rssi_dbm} dBm` }));
    }
    if (rf.slant_ppm !== undefined && rf.slant_ppm !== null) {
      metaRow.appendChild(el("span", { textContent: `Slant ${rf.slant_ppm} ppm` }));
    }
    if (rf.hops !== undefined && rf.hops !== null) {
      metaRow.appendChild(el("span", { textContent: `Hops ${rf.hops}` }));
    }
    if (env.loop_tag) {
      metaRow.appendChild(el("span", { textContent: `[${env.loop_tag}]` }));
    }
    if (env.raw_meta && (env.raw_meta.encryption_active || env.raw_meta.raw_encrypted)) {
      metaRow.appendChild(el("span", { className: "badge-mini enc", textContent: "ENCRYPTED SRC" }));
    }

    metaRow.appendChild(
      el("button", {
        type: "button",
        className: "small fwd-btn",
        textContent: "Forward\u2026",
        on: {
          click: () => openForwardModal(env.id),
        },
      })
    );
    card.appendChild(metaRow);
    return card;
  }

  function renderTimeline(options) {
    const feed = $("timeline");
    const wasNearBottom =
      feed.scrollHeight - feed.scrollTop - feed.clientHeight < 60;

    const visible = state.envelopes.filter(matchesScopeAndSearch);
    $("timelineCount").textContent = `${visible.length} message${visible.length === 1 ? "" : "s"}`;

    clearNode(feed);
    if (!visible.length && !liveSstvFrames.size) {
      feed.appendChild(
        el("div", {
          className: "empty",
          textContent: hasActiveFilter() || state.searchQuery.trim()
            ? "No messages match current filter."
            : "Nothing heard yet.",
        })
      );
    } else {
      for (const env of visible) {
        feed.appendChild(renderEnvelopeCard(env));
      }
      for (const entry of liveSstvFrames.values()) {
        if (!state.filterLinkId || state.filterLinkId === entry.linkId) {
          feed.appendChild(entry.cardEl);
        }
      }
    }

    if ((options && options.forceBottom) || wasNearBottom) {
      feed.scrollTop = feed.scrollHeight;
    }
  }

  // Live SSTV scanline decoder -> ImageData/putImageData
  function handleSstvScanline(ev) {
    if (!ev || ev.pixels_b64 === undefined) return;
    const linkId = String(ev.link_id || "sstv");
    const frameId = String(ev.frame_id ?? "0");
    const key = `${linkId}:${frameId}`;
    const width = Math.max(1, Number(ev.width) || 160);
    const totalLines = Math.max(1, Number(ev.total_lines) || 120);
    const line = Math.max(0, Math.min(totalLines - 1, Number(ev.line) || 0));
    const isColor = Boolean(ev.color);

    let binStr;
    try {
      binStr = atob(ev.pixels_b64);
    } catch (_err) {
      return;
    }

    let entry = liveSstvFrames.get(key);
    if (!entry) {
      const canvas = el("canvas", {
        className: "sstv-canvas",
        width: String(width),
        height: String(totalLines),
      });
      const ctx = canvas.getContext("2d");
      if (ctx) {
        ctx.fillStyle = "#0b0f14";
        ctx.fillRect(0, 0, width, totalLines);
      }
      const statusEl = el("span", {
        className: "env-status",
        textContent: `RX LIVE 1/${totalLines}`,
      });
      const snrEl = el("span", { className: "hint", textContent: "" });
      const cardEl = el(
        "article",
        { className: "env-card rx" },
        el(
          "div",
          { className: "env-head" },
          el("span", { className: "dir-badge rx", textContent: "RX" }),
          el("span", { className: "env-who", textContent: `SSTV (${ev.mode || "sstv"})` }),
          el("span", { className: "env-link-pill", textContent: linkId }),
          statusEl
        ),
        el("div", { className: "sstv-wrap" }, canvas, snrEl)
      );
      entry = {
        key,
        linkId,
        frameId,
        mode: ev.mode || "",
        width,
        totalLines,
        linesSeen: 0,
        canvas,
        ctx,
        statusEl,
        snrEl,
        cardEl,
        loggedDone: false,
      };
      liveSstvFrames.set(key, entry);
      logEther("rx", `SSTV RX frame ${frameId} started (${ev.mode || "sstv"} ${width}x${totalLines} on ${linkId})`);
      const feed = $("timeline");
      const empty = feed.querySelector(".empty");
      if (empty) clearNode(feed);
      feed.appendChild(cardEl);
      feed.scrollTop = feed.scrollHeight;
    }

    if (entry.ctx) {
      const imgData = entry.ctx.createImageData(width, 1);
      const dst = imgData.data;
      if (isColor) {
        for (let x = 0; x < width; x++) {
          const base = x * 3;
          dst[x * 4] = binStr.charCodeAt(base) || 0;
          dst[x * 4 + 1] = binStr.charCodeAt(base + 1) || 0;
          dst[x * 4 + 2] = binStr.charCodeAt(base + 2) || 0;
          dst[x * 4 + 3] = 255;
        }
      } else {
        for (let x = 0; x < width; x++) {
          const yVal = binStr.charCodeAt(x) || 0;
          dst[x * 4] = yVal;
          dst[x * 4 + 1] = yVal;
          dst[x * 4 + 2] = yVal;
          dst[x * 4 + 3] = 255;
        }
      }
      entry.ctx.putImageData(imgData, 0, line);
    }

    entry.linesSeen += 1;
    entry.statusEl.textContent = `RX LIVE ${line + 1}/${totalLines}`;
    const lockTxt = ev.sync_locked ? "SYNC" : "UNLOCKED";
    const snrTxt = ev.snr_est_db != null ? `SNR ${ev.snr_est_db} dB` : "";
    const slantTxt = ev.slant_ppm != null ? `Slant ${ev.slant_ppm} ppm` : "";
    entry.snrEl.textContent = [lockTxt, snrTxt, slantTxt].filter(Boolean).join(" · ");

    if (line + 1 >= totalLines && !entry.loggedDone) {
      entry.loggedDone = true;
      logEther("rx", `SSTV RX frame ${frameId} complete (${totalLines} lines on ${linkId})`);
    }
  }

  function clearMatchingLiveSstv(env) {
    if (!env || env.kind !== "image") return;
    for (const [key, entry] of liveSstvFrames.entries()) {
      if (entry.linkId === env.link_id) {
        liveSstvFrames.delete(key);
        if (entry.cardEl.parentNode) {
          entry.cardEl.remove();
        }
      }
    }
  }

  // ---------------------------------------------------------------------------
  // Hybrid Voice PTT (Hold-to-Talk OR Tap-to-Latch) -> /api/send
  // ---------------------------------------------------------------------------
  function setPttNote(text) {
    $("pttNote").textContent = text;
  }

  async function ensureMic() {
    if (pttStream) return pttStream;
    pttStream = await navigator.mediaDevices.getUserMedia({
      audio: { channelCount: 1, echoCancellation: true, noiseSuppression: true },
    });
    const AC = window.AudioContext || window.webkitAudioContext;
    if (AC) {
      pttAudioCtx = new AC();
      pttAnalyser = pttAudioCtx.createAnalyser();
      pttAnalyser.fftSize = 512;
      pttAudioCtx.createMediaStreamSource(pttStream).connect(pttAnalyser);
    }
    return pttStream;
  }

  function pumpMicLevel() {
    if (!pttAnalyser) return;
    const buf = new Uint8Array(pttAnalyser.frequencyBinCount);
    pttAnalyser.getByteTimeDomainData(buf);
    let peak = 0;
    for (const v of buf) {
      peak = Math.max(peak, Math.abs(v - 128) / 128);
    }
    $("lvl").style.width = `${Math.min(100, peak * 160)}%`;
    pttRaf = requestAnimationFrame(pumpMicLevel);
  }

  async function uploadVoiceBlob(blob, filename) {
    const vLink = resolveVoiceLink();
    if (!vLink) {
      setPttNote("No voice-capable link (crowcall / lxmf) configured.");
      logEther("drop", "TX voice blocked: no voice-capable link");
      return;
    }

    const selLink = getSelectedComposerLink();
    const sameLink = Boolean(selLink && selLink.link_id === vLink.link_id);
    const contactId = sameLink ? $("compContact").value || "" : "";
    const recipient = sameLink ? $("compRecipient").value.trim() : "";
    const mode = sameLink ? $("compMode").value || "" : "";

    const fd = new FormData();
    fd.append("link_id", vLink.link_id);
    if (contactId) fd.append("contact_id", contactId);
    fd.append("recipient", recipient);
    fd.append("mode", mode);
    fd.append("kind", "voice");
    fd.append("file", blob, filename);

    setPttNote(`Transmitting voice (${formatBytes(blob.size)}) via ${vLink.link_id}...`);
    try {
      const resp = await apiFetch("/api/send", { method: "POST", body: fd });
      if (resp && resp.envelope) {
        upsertEnvelope(resp.envelope);
        renderTimeline({ forceBottom: true });
      } else {
        await loadState();
      }
      setPttNote(`Voice sent via ${vLink.link_id} (${formatBytes(blob.size)}).`);
      logEther("tx", `TX voice ${formatBytes(blob.size)} -> ${vLink.link_id}${recipient ? " (" + recipient + ")" : ""}`);
    } catch (err) {
      if (!(err instanceof AuthRequiredError)) {
        setPttNote(`Voice send failed: ${err.message}`);
        logEther("drop", `TX voice failed (${vLink.link_id}): ${err.message}`);
      }
    }
  }

  async function startPttRecording() {
    if (pttRecorder && pttRecorder.state === "recording") return;
    if (!resolveVoiceLink()) {
      setPttNote("No voice-capable link (crowcall / lxmf) configured.");
      return;
    }
    if (!navigator.mediaDevices || !navigator.mediaDevices.getUserMedia) {
      $("mobRec").hidden = false;
      setPttNote("Browser mic unavailable — use Phone Mic or Audio File below.");
      return;
    }

    try {
      await ensureMic();
      if (pttAudioCtx && pttAudioCtx.state === "suspended") {
        pttAudioCtx.resume().catch(() => {});
      }
    } catch (_err) {
      $("mobRec").hidden = false;
      setPttNote("Microphone blocked — check permissions or use Audio File below.");
      return;
    }

    pttChunks = [];
    pttCancelled = false;
    const candidates = [
      "audio/webm;codecs=opus",
      "audio/webm",
      "audio/mp4",
      "audio/ogg;codecs=opus",
      "audio/ogg",
    ];
    const mime =
      typeof MediaRecorder !== "undefined" && typeof MediaRecorder.isTypeSupported === "function"
        ? candidates.find((t) => MediaRecorder.isTypeSupported(t)) || ""
        : "";
    try {
      pttRecorder = mime
        ? new MediaRecorder(pttStream, { mimeType: mime })
        : new MediaRecorder(pttStream);
    } catch (_err) {
      $("mobRec").hidden = false;
      setPttNote("Browser recorder unsupported — use Phone Mic below.");
      return;
    }

    pttRecorder.addEventListener("dataavailable", (e) => {
      if (e.data && e.data.size > 0) pttChunks.push(e.data);
    });
    pttRecorder.addEventListener("stop", () => {
      if (pttCancelled) return;
      const mt = (pttRecorder && pttRecorder.mimeType) || "";
      const blob = new Blob(pttChunks, mt ? { type: mt } : undefined);
      if (blob.size < 1000) {
        setPttNote("Too short — hold longer or tap to latch.");
        return;
      }
      const low = mt.toLowerCase();
      const ext = low.includes("mp4") ? "m4a" : low.includes("ogg") ? "ogg" : low.includes("wav") ? "wav" : "webm";
      uploadVoiceBlob(blob, `ptt-${Date.now()}.${ext}`);
    });

    pttRecorder.start();
    $("rec").classList.add("on");
    $("recCancelBtn").hidden = false;
    $("rec").textContent = "Recording\u2026";
    setPttNote("Recording — release to send, or tap Cancel.");
    if (pttAnalyser) {
      pttRaf = requestAnimationFrame(pumpMicLevel);
    }
  }

  function stopPttRecording(sendIt) {
    pttCancelled = !sendIt;
    pttLatched = false;
    if (pttRecorder && pttRecorder.state === "recording") {
      pttRecorder.stop();
    }
    $("rec").classList.remove("on");
    $("recCancelBtn").hidden = true;
    $("rec").textContent = "Hold or Tap to Record";
    if (pttRaf) {
      cancelAnimationFrame(pttRaf);
      pttRaf = null;
    }
    $("lvl").style.width = "0";
    if (!sendIt) {
      setPttNote("Recording cancelled.");
    }
  }

  function releaseMediaResources() {
    if (pttStream) {
      for (const tr of pttStream.getTracks()) {
        try {
          tr.stop();
        } catch (_err) {
          // Ignore track stop errors.
        }
      }
      pttStream = null;
    }
    if (pttAudioCtx) {
      pttAudioCtx.close().catch(() => {});
      pttAudioCtx = null;
      pttAnalyser = null;
    }
  }

  // ---------------------------------------------------------------------------
  // Rendering: Capability-Driven Message / Media Composer
  // ---------------------------------------------------------------------------
  function getSelectedComposerLink() {
    return state.linksById.get($("compLink").value) || state.links[0] || null;
  }

  function onComposerContactChange() {
    const contactId = $("compContact").value;
    if (!contactId) return;
    const c = state.contactsById.get(contactId);
    if (!c) return;
    const endpoints = Array.isArray(c.endpoints) ? c.endpoints : [];

    let curLink = getSelectedComposerLink();
    let matchedEp =
      curLink &&
      endpoints.find(
        (ep) =>
          ep.link_id === curLink.link_id ||
          ep.scheme === curLink.link_kind
      );

    if (!matchedEp && c.preferred_link_id && state.linksById.has(c.preferred_link_id)) {
      $("compLink").value = c.preferred_link_id;
      curLink = getSelectedComposerLink();
      matchedEp = endpoints.find(
        (ep) =>
          ep.link_id === curLink.link_id ||
          ep.scheme === curLink.link_kind
      );
    }

    if (!matchedEp && endpoints.length) {
      const ep = endpoints[0];
      const byId = ep.link_id && state.linksById.get(ep.link_id);
      const byKind = state.links.find((l) => l.link_kind === ep.scheme);
      const targetLink = byId || byKind;
      if (targetLink) {
        $("compLink").value = targetLink.link_id;
        matchedEp = ep;
      }
    }

    if (matchedEp) {
      $("compRecipient").value = matchedEp.address || "";
    } else if (c.callsign) {
      $("compRecipient").value = c.callsign;
    }

    onComposerLinkChange();
  }

  function onComposerLinkChange() {
    const link = getSelectedComposerLink();
    const modeSel = $("compMode");
    clearNode(modeSel);
    updateVoiceLinkStatus();

    if (!link) {
      $("compCapsSummary").textContent = "No active link";
      $("rigSwitchNotice").hidden = true;
      $("voiceOnlyNotice").hidden = true;
      return;
    }

    const caps = link.capabilities;
    if (caps.modes.length) {
      for (const m of caps.modes) {
        modeSel.appendChild(el("option", { value: m, textContent: m }));
      }
      if (link.mode && caps.modes.includes(link.mode)) {
        modeSel.value = link.mode;
      }
      modeSel.disabled = false;
    } else {
      modeSel.appendChild(el("option", { value: "", textContent: link.mode || "default" }));
      modeSel.disabled = true;
    }

    const tabBtns = $("kindTabs").querySelectorAll("button[data-kind]");
    const supported = new Set(caps.kinds);
    let anyComposeKind = false;
    for (const btn of tabBtns) {
      const k = btn.dataset.kind;
      const ok = supported.has(k);
      if (ok) anyComposeKind = true;
      btn.disabled = !ok;
      btn.classList.toggle("active", ok && k === state.composerKind);
    }

    const voiceOnly = !anyComposeKind && supported.has("voice");
    $("voiceOnlyNotice").hidden = !voiceOnly;
    if (voiceOnly) {
      for (const p of document.querySelectorAll("[data-kind-panel]")) {
        p.hidden = true;
      }
      $("compSendBtn").disabled = true;
    } else if (!supported.has(state.composerKind)) {
      const fallback = COMPOSE_KINDS.find((k) => supported.has(k)) || "text";
      setComposerKind(fallback);
    } else {
      setComposerKind(state.composerKind);
    }

    const bits = [];
    bits.push(caps.regulatory_domain === "amateur_part97" ? "Part-97" : caps.regulatory_domain);
    if (caps.encryption_active) bits.push("Enc");
    if (caps.max_text_bytes != null) bits.push(`Max ${caps.max_text_bytes}B`);
    if (caps.max_image_dims) bits.push(`${caps.max_image_dims[0]}x${caps.max_image_dims[1]}`);
    $("compCapsSummary").textContent = bits.join(" · ");

    renderRigSwitchNotice(link);
    if (!voiceOnly) {
      updateComposerByteCounter();
    }
    updateImagePreviewDims();
  }

  function renderRigSwitchNotice(link) {
    const notice = $("rigSwitchNotice");
    if (!link) {
      notice.hidden = true;
      return;
    }
    const groupName = link.capabilities.radio_group || "independent";
    if (groupName === "independent" || !link.capabilities.half_duplex_rf) {
      notice.hidden = true;
      return;
    }
    const rig = state.rigs[groupName] || getPrimaryRig();
    if (!rig) {
      notice.hidden = true;
      return;
    }
    const activeId =
      rig.active_adapter_id || (rig.rig_state && rig.rig_state.owner_id) || "";
    const activeClean = String(activeId).replace(/^[a-z]+:/, "");
    if (activeClean && activeClean !== link.link_id) {
      notice.textContent = `Rig Notice: ${groupName} is on "${activeClean}". Transmitting on "${link.link_id}" will park "${activeClean}" and switch rig/VFO.`;
      notice.hidden = false;
    } else {
      notice.hidden = true;
    }
  }

  function setComposerKind(kind) {
    state.composerKind = kind;
    const tabBtns = $("kindTabs").querySelectorAll("button[data-kind]");
    for (const btn of tabBtns) {
      btn.classList.toggle("active", btn.dataset.kind === kind && !btn.disabled);
    }
    const panels = document.querySelectorAll("[data-kind-panel]");
    for (const p of panels) {
      p.hidden = p.dataset.kindPanel !== kind;
    }
    updateComposerByteCounter();
  }

  function updateComposerByteCounter() {
    const link = getSelectedComposerLink();
    if (!link) return;
    if (!$("voiceOnlyNotice").hidden) {
      $("compSendBtn").disabled = true;
      return;
    }
    const maxBytes = link.capabilities.max_text_bytes;

    if (state.composerKind === "text") {
      const len = utf8ByteLength($("compText").value);
      const row = $("byteRow");
      const counter = $("byteCounter");
      if (maxBytes != null) {
        counter.textContent = `${len} / ${maxBytes} bytes UTF-8`;
        const over = len > maxBytes;
        row.classList.toggle("over", over);
        $("compSendBtn").disabled = over;
      } else {
        counter.textContent = `${len} bytes UTF-8`;
        row.classList.remove("over");
        $("compSendBtn").disabled = false;
      }
    } else if (state.composerKind === "image") {
      const len = utf8ByteLength($("compImageCaption").value);
      const row = $("imageByteRow");
      const counter = $("imageByteCounter");
      if (maxBytes != null) {
        counter.textContent = `${len} / ${maxBytes} bytes UTF-8`;
        const over = len > maxBytes;
        row.classList.toggle("over", over);
        $("compSendBtn").disabled = over;
      } else {
        counter.textContent = `${len} bytes UTF-8`;
        row.classList.remove("over");
        $("compSendBtn").disabled = false;
      }
    } else {
      $("compSendBtn").disabled = false;
    }
  }

  function updateImagePreviewDims() {
    const link = getSelectedComposerLink();
    const dims = link && link.capabilities.max_image_dims;
    const canvas = $("compImagePreview");
    const w = dims ? dims[0] : 320;
    const h = dims ? dims[1] : 240;
    if (!state.composerImageFile) {
      canvas.width = w;
      canvas.height = h;
      const ctx = canvas.getContext("2d");
      if (ctx) {
        ctx.fillStyle = "#0d131a";
        ctx.fillRect(0, 0, w, h);
        ctx.fillStyle = "#6f9a8d";
        ctx.font = "12px monospace";
        ctx.fillText(`Preview ${w}x${h}`, 10, 22);
      }
      $("compImageInfo").textContent = dims
        ? `Target SSTV frame: ${w}x${h}`
        : "Original image dimensions";
      return;
    }
    const url = URL.createObjectURL(state.composerImageFile);
    const img = new Image();
    img.addEventListener("load", () => {
      const targetW = dims ? dims[0] : Math.min(320, img.naturalWidth || 320);
      const targetH = dims ? dims[1] : Math.min(240, img.naturalHeight || 240);
      canvas.width = targetW;
      canvas.height = targetH;
      const ctx = canvas.getContext("2d");
      if (ctx) {
        ctx.drawImage(img, 0, 0, targetW, targetH);
      }
      $("compImageInfo").textContent = `Scaled preview: ${targetW}x${targetH} (${formatBytes(
        state.composerImageFile.size
      )})`;
      URL.revokeObjectURL(url);
    });
    img.src = url;
  }

  function updateFileImagePreview() {
    const wrap = $("compFilePreviewWrap");
    const canvas = $("compFilePreview");
    const info = $("compFilePreviewInfo");
    const f = state.composerFile;
    if (!wrap || !canvas || !info) return;
    if (!isImageFile(f)) {
      wrap.hidden = true;
      return;
    }
    wrap.hidden = false;
    const url = URL.createObjectURL(f);
    const img = new Image();
    img.addEventListener("load", () => {
      const srcW = img.naturalWidth || 320;
      const srcH = img.naturalHeight || 240;
      const scale = Math.min(1, 320 / srcW, 240 / srcH);
      const targetW = Math.max(1, Math.round(srcW * scale));
      const targetH = Math.max(1, Math.round(srcH * scale));
      canvas.width = targetW;
      canvas.height = targetH;
      const ctx = canvas.getContext("2d");
      if (ctx) {
        ctx.drawImage(img, 0, 0, targetW, targetH);
      }
      info.textContent = `Preview: ${srcW}x${srcH} (${formatBytes(f.size)})`;
      URL.revokeObjectURL(url);
    });
    img.addEventListener("error", () => {
      URL.revokeObjectURL(url);
    });
    img.src = url;
  }

  function canvasToBlobAsync(canvas, mime, quality) {
    return new Promise((resolve) => {
      canvas.toBlob((blob) => resolve(blob), mime, quality);
    });
  }

  async function shrinkImageForRf(file) {
    const TARGET_BYTES = 6 * 1024;
    const url = URL.createObjectURL(file);
    let img;
    try {
      img = await new Promise((resolve, reject) => {
        const image = new Image();
        image.addEventListener("load", () => resolve(image));
        image.addEventListener("error", () => reject(new Error("Could not decode image")));
        image.src = url;
      });
    } finally {
      URL.revokeObjectURL(url);
    }

    const srcW = img.naturalWidth || img.width || 320;
    const srcH = img.naturalHeight || img.height || 240;
    const canvas = document.createElement("canvas");
    const ctx = canvas.getContext("2d");
    if (!ctx) {
      throw new Error("Canvas 2D context unavailable");
    }

    const attempts = [
      { maxW: 320, maxH: 240, qualities: [0.65, 0.55, 0.45, 0.35, 0.25] },
      { maxW: 240, maxH: 180, qualities: [0.45, 0.35, 0.25] },
      { maxW: 160, maxH: 120, qualities: [0.45, 0.35, 0.25] },
    ];

    let bestBlob = null;
    for (const step of attempts) {
      const scale = Math.min(1, step.maxW / srcW, step.maxH / srcH);
      const w = Math.max(1, Math.round(srcW * scale));
      const h = Math.max(1, Math.round(srcH * scale));
      canvas.width = w;
      canvas.height = h;
      ctx.clearRect(0, 0, w, h);
      ctx.drawImage(img, 0, 0, w, h);

      for (const q of step.qualities) {
        const blob = await canvasToBlobAsync(canvas, "image/webp", q);
        if (blob && blob.type === "image/webp") {
          if (!bestBlob || blob.size < bestBlob.size) {
            bestBlob = blob;
          }
          if (blob.size <= TARGET_BYTES) {
            return { blob, width: w, height: h };
          }
        }
      }

      ctx.fillStyle = "#000000";
      ctx.fillRect(0, 0, w, h);
      ctx.drawImage(img, 0, 0, w, h);
      for (const q of step.qualities) {
        const blob = await canvasToBlobAsync(canvas, "image/jpeg", q);
        if (blob) {
          if (!bestBlob || blob.size < bestBlob.size) {
            bestBlob = blob;
          }
          if (blob.size <= TARGET_BYTES) {
            return { blob, width: w, height: h };
          }
        }
      }
    }

    if (!bestBlob) {
      throw new Error("Image compression failed");
    }
    return { blob: bestBlob, width: canvas.width, height: canvas.height };
  }

  async function handleShrinkComposerImage(mode) {
    const isImgMode = mode === "image";
    const origFile = isImgMode ? state.composerImageFile : state.composerFile;
    if (!origFile || !isImageFile(origFile)) return;

    const btn = isImgMode ? $("compImageShrinkBtn") : $("compFileShrinkBtn");
    const statusEl = isImgMode ? $("compImageShrinkStatus") : $("compFileShrinkStatus");
    const origSize = origFile.size;
    btn.disabled = true;
    btn.textContent = "Shrinking\u2026";
    try {
      const { blob } = await shrinkImageForRf(origFile);
      let finalFile = origFile;
      if (blob.size < origSize) {
        const ext = blob.type === "image/webp" ? "webp" : "jpg";
        const baseName = String(origFile.name || "photo").replace(/\.[^.]+$/, "") || "photo";
        finalFile = new File([blob], `${baseName}-rf.${ext}`, {
          type: blob.type,
          lastModified: Date.now(),
        });
      }
      const savedPct =
        origSize > 0 ? Math.max(0, Math.round((1 - finalFile.size / origSize) * 100)) : 0;
      const summary = `${formatKb(origSize)} KB -> ${formatKb(finalFile.size)} KB (${savedPct}% saved)`;

      if (isImgMode) {
        state.composerImageFile = finalFile;
        $("compImageFileName").textContent = `${finalFile.name} (${formatBytes(finalFile.size)})`;
        updateImagePreviewDims();
      } else {
        state.composerFile = finalFile;
        $("compFileInfo").textContent = `${finalFile.name} (${formatBytes(finalFile.size)})`;
        updateFileImagePreview();
      }
      statusEl.textContent = summary;
      statusEl.hidden = false;
      setComposerFeedback(`Photo shrunk: ${summary}`, false);
    } catch (err) {
      setComposerFeedback(`Shrink failed: ${err.message}`, true);
    } finally {
      btn.disabled = false;
      btn.textContent = "Shrink for RF (~4 KB)";
    }
  }

  function updatePositionGridPreview() {
    const lat = $("compLat").value;
    const lon = $("compLon").value;
    $("compGridPreview").textContent =
      lat !== "" && lon !== "" ? toMaidenhead6(lat, lon) : "------";
  }

  function setComposerFeedback(msg, isError) {
    const fb = $("compFeedback");
    fb.textContent = msg || "";
    fb.className = `feedback${isError ? " err" : msg ? " ok" : ""}`;
  }

  // ---------------------------------------------------------------------------
  // Live FastBW Slow-Scan Video Streamer (64x48 grayscale, 3 frames/batch)
  // ---------------------------------------------------------------------------
  function sleepAbortable(ms, signal) {
    return new Promise((resolve) => {
      if (signal && signal.aborted) {
        resolve(false);
        return;
      }
      const timer = setTimeout(() => {
        if (signal) signal.removeEventListener("abort", onAbort);
        resolve(true);
      }, ms);
      const onAbort = () => {
        clearTimeout(timer);
        resolve(false);
      };
      if (signal) {
        signal.addEventListener("abort", onAbort, { once: true });
      }
    });
  }

  function updateVideoUi(active, statusText) {
    const startBtn = $("compVideoStartBtn");
    const stopBtn = $("compVideoStopBtn");
    const statusEl = $("compVideoStatus");
    if (startBtn) startBtn.disabled = Boolean(active);
    if (stopBtn) stopBtn.disabled = !active;
    if (statusEl && statusText !== undefined) {
      statusEl.textContent = statusText;
    }
  }

  function toGrayscaleCanvas(ctx, w, h) {
    const imgData = ctx.getImageData(0, 0, w, h);
    const data = imgData.data;
    for (let i = 0; i < data.length; i += 4) {
      const y = Math.round(0.299 * data[i] + 0.587 * data[i + 1] + 0.114 * data[i + 2]);
      data[i] = y;
      data[i + 1] = y;
      data[i + 2] = y;
      data[i + 3] = 255;
    }
    ctx.putImageData(imgData, 0, 0);
  }

  function drawFastbwTestPattern(ctx, w, h, frameIdx, label) {
    ctx.fillStyle = "#121212";
    ctx.fillRect(0, 0, w, h);

    for (let step = 0; step < 8; step++) {
      const lum = Math.round(32 + (step * 223) / 7);
      ctx.fillStyle = `rgb(${lum},${lum},${lum})`;
      ctx.fillRect(Math.floor((step * w) / 8), 2, Math.ceil(w / 8), 4);
    }

    const barW = 8;
    const maxX = w - barW;
    const phase = frameIdx % 12;
    const pos = phase <= 6 ? phase / 6 : (12 - phase) / 6;
    const barX = Math.round(pos * maxX);
    for (let tail = 4; tail >= 1; tail--) {
      const tx = barX - tail;
      if (tx >= 0) {
        const lum = 48 + (5 - tail) * 32;
        ctx.fillStyle = `rgb(${lum},${lum},${lum})`;
        ctx.fillRect(tx, 7, 1, 27);
      }
    }
    ctx.fillStyle = "#fafafa";
    ctx.fillRect(barX, 7, barW, 27);

    const tag = `F${(frameIdx % 99) + 1}`;
    ctx.fillStyle = "#000000";
    ctx.fillRect(19, 13, 26, 15);
    ctx.fillStyle = "#ffffff";
    ctx.font = "bold 11px monospace";
    ctx.textAlign = "center";
    ctx.textBaseline = "middle";
    ctx.fillText(tag, w / 2, 21);

    ctx.fillStyle = "#d0d0d0";
    ctx.font = "8px monospace";
    ctx.fillText(String(label || "HOWLINK").toUpperCase().slice(0, 10), w / 2, 41);
  }

  function canvasToPngBase64(canvas) {
    const dataUrl = canvas.toDataURL("image/png");
    const comma = dataUrl.indexOf(",");
    return comma >= 0 ? dataUrl.slice(comma + 1) : dataUrl;
  }

  function releaseFastbwCamera() {
    if (fastbwStream) {
      for (const tr of fastbwStream.getTracks()) {
        try {
          tr.stop();
        } catch (_err) {
          // Ignore track stop errors.
        }
      }
      fastbwStream = null;
    }
    if (fastbwVideoEl) {
      fastbwVideoEl.srcObject = null;
      fastbwVideoEl = null;
    }
  }

  function stopFastbwVideo(reason) {
    fastbwStreaming = false;
    if (fastbwAbort) {
      fastbwAbort.abort();
      fastbwAbort = null;
    }
    releaseFastbwCamera();
    const summary = reason || `Stopped (${fastbwBatchCount} batch${fastbwBatchCount === 1 ? "" : "es"}, ${fastbwFrameCount} frames sent)`;
    updateVideoUi(false, summary);
    logEther("sys", `FastBW video: ${summary}`);
  }

  async function startFastbwVideo() {
    if (fastbwStreaming) return;
    const link = getSelectedComposerLink();
    if (!link) {
      updateVideoUi(false, "No link selected.");
      setComposerFeedback("Select an SSTV link before streaming FastBW video.", true);
      return;
    }
    if (String(link.link_kind || "").toLowerCase() !== "sstv") {
      const msg = `Selected link "${link.link_id}" is not an SSTV adapter.`;
      updateVideoUi(false, msg);
      setComposerFeedback(msg, true);
      return;
    }

    const recipient = $("compRecipient").value.trim() || "CQ";
    const W = 64;
    const H = 48;
    const offscreen = document.createElement("canvas");
    offscreen.width = W;
    offscreen.height = H;
    const offCtx = offscreen.getContext("2d", { willReadFrequently: true });
    if (!offCtx) {
      updateVideoUi(false, "Canvas 2D context unavailable.");
      return;
    }

    const preview = $("compImagePreview");
    const previewCtx = preview ? preview.getContext("2d") : null;
    if (preview) {
      preview.width = W;
      preview.height = H;
    }

    fastbwStreaming = true;
    fastbwBatchCount = 0;
    fastbwFrameCount = 0;
    fastbwAbort = new AbortController();
    const signal = fastbwAbort.signal;
    updateVideoUi(true, "Initializing video source...");

    let usingCamera = false;
    if (navigator.mediaDevices && navigator.mediaDevices.getUserMedia) {
      try {
        const stream = await navigator.mediaDevices.getUserMedia({ video: true });
        if (!fastbwStreaming) {
          for (const tr of stream.getTracks()) tr.stop();
          return;
        }
        const video = document.createElement("video");
        video.muted = true;
        video.playsInline = true;
        video.srcObject = stream;
        await video.play();
        fastbwStream = stream;
        fastbwVideoEl = video;
        usingCamera = true;
      } catch (_err) {
        releaseFastbwCamera();
        usingCamera = false;
      }
    }

    if (!fastbwStreaming) {
      releaseFastbwCamera();
      return;
    }

    const sourceLabel = usingCamera ? "Camera" : "Test pattern";
    const callLabel = (state.station && state.station.callsign) || "HOWLINK";
    updateVideoUi(true, `${sourceLabel} active · capturing batch 1...`);
    setComposerFeedback(`FastBW video started on ${link.link_id} (${sourceLabel}).`, false);
    logEther("tx", `FastBW video started on ${link.link_id} (${sourceLabel})`);

    try {
      while (fastbwStreaming && !signal.aborted) {
        const framesB64 = [];
        for (let i = 0; i < 3; i++) {
          if (!fastbwStreaming || signal.aborted) break;
          if (usingCamera && fastbwVideoEl && fastbwVideoEl.readyState >= 2) {
            offCtx.drawImage(fastbwVideoEl, 0, 0, W, H);
            toGrayscaleCanvas(offCtx, W, H);
          } else {
            drawFastbwTestPattern(offCtx, W, H, fastbwFrameCount + i, callLabel);
          }
          if (previewCtx) {
            previewCtx.drawImage(offscreen, 0, 0, W, H);
          }
          framesB64.push(canvasToPngBase64(offscreen));
          if (i < 2) {
            const ok = await sleepAbortable(100, signal);
            if (!ok) break;
          }
        }
        if (!fastbwStreaming || signal.aborted || framesB64.length < 3) break;

        updateVideoUi(
          true,
          `${sourceLabel} · sending batch ${fastbwBatchCount + 1} (3 frames) to ${link.link_id}...`
        );
        await apiFetch("/api/sstv/video", {
          method: "POST",
          signal,
          json: {
            link_id: link.link_id,
            recipient,
            frames_b64: framesB64,
          },
        });
        fastbwBatchCount += 1;
        fastbwFrameCount += framesB64.length;
        logEther("tx", `FastBW batch #${fastbwBatchCount} (3f) -> ${link.link_id}`);
        updateVideoUi(
          true,
          `${sourceLabel} · sent batch ${fastbwBatchCount} (${fastbwFrameCount} frames)`
        );
        if (!fastbwStreaming || signal.aborted) break;
        await sleepAbortable(150, signal);
      }
      if (fastbwStreaming) {
        stopFastbwVideo();
      }
    } catch (err) {
      if (err && err.name === "AbortError") {
        return;
      }
      if (err instanceof AuthRequiredError) {
        stopFastbwVideo("Stopped (authentication required)");
        return;
      }
      const msg = err && err.message ? err.message : "Stream error";
      stopFastbwVideo(`Error: ${msg}`);
      setComposerFeedback(`FastBW video error: ${msg}`, true);
    }
  }

  // ---------------------------------------------------------------------------
  // Tactical Quick Macros & ICS-213 General Message
  // ---------------------------------------------------------------------------
  async function sendQuickMacro(macroId, btn) {
    const link = getSelectedComposerLink();
    if (!link) {
      setComposerFeedback("No link available for macro.", true);
      return;
    }
    const contactId = $("compContact").value || null;
    const recipient = $("compRecipient").value.trim();
    if (btn) btn.disabled = true;
    setComposerFeedback(`Sending macro ${macroId} via ${link.link_id}...`, false);
    try {
      const resp = await apiFetch("/api/emcomm/macro", {
        method: "POST",
        json: {
          link_id: link.link_id,
          macro_id: macroId,
          contact_id: contactId,
          recipient,
        },
      });
      if (resp && resp.envelope) {
        upsertEnvelope(resp.envelope);
        renderTimeline({ forceBottom: true });
      } else {
        await loadState();
      }
      const sentText = resp && resp.text ? `: ${resp.text}` : ".";
      setComposerFeedback(`Macro sent via ${link.link_id}${sentText}`, false);
      logEther("tx", `TX macro ${macroId} -> ${link.link_id}${sentText}`);
    } catch (err) {
      if (!(err instanceof AuthRequiredError)) {
        setComposerFeedback(`Macro failed: ${err.message}`, true);
        logEther("drop", `TX macro ${macroId} failed: ${err.message}`);
      }
    } finally {
      if (btn) btn.disabled = false;
    }
  }

  function openIcs213Modal() {
    const link = getSelectedComposerLink();
    const summary = $("ics213TargetSummary");
    clearNode(summary);
    if (link) {
      const fmt = String(link.link_kind || "").toLowerCase() === "fldigi" ? "FLMSG (WRAP)" : "Compact text";
      const recip = $("compRecipient").value.trim() || "broadcast";
      summary.appendChild(
        el("div", {
          textContent: `Target: ${link.link_id} (${link.link_kind}) · Recipient: ${recip} · Format: ${fmt}`,
        })
      );
    } else {
      summary.appendChild(el("div", { textContent: "No link selected." }));
    }

    const fromInput = $("icsFromName");
    if (!fromInput.value.trim()) {
      fromInput.value = ownStationCall();
    }

    $("ics213Error").hidden = true;
    $("ics213Error").textContent = "";
    $("ics213Dialog").showModal();
  }

  async function submitIcs213Form(ev) {
    ev.preventDefault();
    const errEl = $("ics213Error");
    errEl.hidden = true;
    errEl.textContent = "";

    const link = getSelectedComposerLink();
    if (!link) {
      errEl.textContent = "No target link selected.";
      errEl.hidden = false;
      return;
    }

    const payload = {
      link_id: link.link_id,
      contact_id: $("compContact").value || null,
      recipient: $("compRecipient").value.trim(),
      incident_name: $("icsIncidentName").value.trim(),
      to_name: $("icsToName").value.trim(),
      to_position: $("icsToPosition").value.trim(),
      from_name: $("icsFromName").value.trim(),
      from_position: $("icsFromPosition").value.trim(),
      subject: $("icsSubject").value.trim(),
      message: $("icsMessage").value.trim(),
    };

    if (!payload.incident_name || !payload.to_name || !payload.from_name || !payload.subject || !payload.message) {
      errEl.textContent = "Incident Name, To Name, From Name, Subject, and Message are required.";
      errEl.hidden = false;
      return;
    }

    const submitBtn = $("ics213SubmitBtn");
    submitBtn.disabled = true;
    try {
      const resp = await apiFetch("/api/emcomm/ics213", {
        method: "POST",
        json: payload,
      });
      if (resp && resp.envelope) {
        upsertEnvelope(resp.envelope);
        renderTimeline({ forceBottom: true });
      } else {
        await loadState();
      }
      const fmt = (resp && resp.format) || "compact";
      $("ics213Form").reset();
      $("ics213Dialog").close();
      setComposerFeedback(`ICS-213 transmitted via ${link.link_id} (${fmt}).`, false);
      logEther("tx", `TX ICS-213 "${payload.subject}" -> ${link.link_id} (${fmt})`);
    } catch (err) {
      if (!(err instanceof AuthRequiredError)) {
        errEl.textContent = err.message || "ICS-213 transmit failed.";
        errEl.hidden = false;
      }
    } finally {
      submitBtn.disabled = false;
    }
  }

  // ---------------------------------------------------------------------------
  // Composer Transmit (Text / Image / File / Position)
  // ---------------------------------------------------------------------------
  async function sendComposerMessage() {
    const link = getSelectedComposerLink();
    if (!link) {
      setComposerFeedback("No link available.", true);
      return;
    }

    const kind = state.composerKind;
    const contactId = $("compContact").value || null;
    const recipient = $("compRecipient").value.trim();
    const mode = $("compMode").value || "";

    $("compSendBtn").disabled = true;
    setComposerFeedback(`Transmitting via ${link.link_id}...`, false);

    try {
      let resp;
      if (kind === "text") {
        const text = $("compText").value;
        if (!text.trim()) {
          throw new Error("Message text is empty");
        }
        resp = await apiFetch("/api/send", {
          method: "POST",
          json: {
            link_id: link.link_id,
            contact_id: contactId,
            recipient,
            mode,
            kind: "text",
            text,
          },
        });
        $("compText").value = "";
        updateComposerByteCounter();
      } else if (kind === "position") {
        const lat = parseFloat($("compLat").value);
        const lon = parseFloat($("compLon").value);
        if (!Number.isFinite(lat) || !Number.isFinite(lon)) {
          throw new Error("Valid latitude and longitude are required");
        }
        const altRaw = $("compAlt").value.trim();
        const alt_m = altRaw !== "" ? parseFloat(altRaw) : null;
        resp = await apiFetch("/api/send", {
          method: "POST",
          json: {
            link_id: link.link_id,
            contact_id: contactId,
            recipient,
            mode,
            kind: "position",
            lat,
            lon,
            alt_m: Number.isFinite(alt_m) ? alt_m : null,
            text: $("compPosComment").value.trim(),
          },
        });
      } else if (kind === "image") {
        const fd = new FormData();
        fd.append("link_id", link.link_id);
        if (contactId) fd.append("contact_id", contactId);
        fd.append("recipient", recipient);
        fd.append("mode", mode);
        fd.append("kind", "image");
        fd.append("text", $("compImageCaption").value.trim());
        if (state.composerImageFile) {
          fd.append("file", state.composerImageFile, state.composerImageFile.name);
        }
        resp = await apiFetch("/api/send", { method: "POST", body: fd });
      } else if (kind === "file") {
        if (!state.composerFile) {
          throw new Error("Select a file to send");
        }
        const fd = new FormData();
        fd.append("link_id", link.link_id);
        if (contactId) fd.append("contact_id", contactId);
        fd.append("recipient", recipient);
        fd.append("mode", mode);
        fd.append("kind", "file");
        fd.append("text", $("compFileCaption").value.trim() || state.composerFile.name);
        fd.append("file", state.composerFile, state.composerFile.name);
        resp = await apiFetch("/api/send", { method: "POST", body: fd });
      }

      if (resp && resp.envelope) {
        upsertEnvelope(resp.envelope);
        renderTimeline({ forceBottom: true });
        logEther("tx", `TX ${summarizeEnvelopeForLog(resp.envelope)}`);
      } else {
        await loadState();
        logEther("tx", `TX ${kind} -> ${link.link_id}`);
      }
      setComposerFeedback("Transmitted / queued.", false);
    } catch (err) {
      if (!(err instanceof AuthRequiredError)) {
        setComposerFeedback(`Send failed: ${err.message}`, true);
        logEther("drop", `TX ${kind} failed (${link.link_id}): ${err.message}`);
      }
    } finally {
      updateComposerByteCounter();
    }
  }

  // ---------------------------------------------------------------------------
  // Forward Modal (<dialog>) & Pre-Flight Compatibility Check
  // ---------------------------------------------------------------------------
  function openForwardModal(envelopeId) {
    const env = state.envelopesById.get(envelopeId);
    if (!env) return;
    state.forwardingEnvelopeId = envelopeId;

    const summary = $("fwdSummary");
    clearNode(summary);
    summary.appendChild(
      el("div", {
        textContent: `Source: ${env.link_id} (${env.link_kind}) · Kind: ${env.kind} · From: ${env.sender}`,
      })
    );
    if (env.text) {
      summary.appendChild(
        el("div", {
          textContent: `Body: ${env.text.slice(0, 140)}${env.text.length > 140 ? "..." : ""}`,
        })
      );
    }

    const fwdLink = $("fwdLink");
    const other = state.links.find((l) => l.link_id !== env.link_id);
    if (other) {
      fwdLink.value = other.link_id;
    }

    $("fwdContact").value = "";
    $("fwdRecipient").value = "";
    $("fwdTruncate").checked = false;
    $("fwdDeclassify").checked = false;
    $("fwdError").hidden = true;
    $("fwdError").textContent = "";

    onForwardLinkChange();
    $("forwardDialog").showModal();
  }

  function onForwardLinkChange() {
    const link = state.linksById.get($("fwdLink").value);
    const modeSel = $("fwdMode");
    clearNode(modeSel);
    if (link && link.capabilities.modes.length) {
      for (const m of link.capabilities.modes) {
        modeSel.appendChild(el("option", { value: m, textContent: m }));
      }
      if (link.mode && link.capabilities.modes.includes(link.mode)) {
        modeSel.value = link.mode;
      }
      modeSel.disabled = false;
    } else {
      modeSel.appendChild(el("option", { value: "", textContent: "default" }));
      modeSel.disabled = true;
    }
    evaluateForwardPreflight();
  }

  function onForwardContactChange() {
    const cid = $("fwdContact").value;
    if (!cid) return;
    const c = state.contactsById.get(cid);
    if (!c) return;
    const link = state.linksById.get($("fwdLink").value);
    const endpoints = Array.isArray(c.endpoints) ? c.endpoints : [];
    const matched =
      link &&
      endpoints.find(
        (ep) => ep.link_id === link.link_id || ep.scheme === link.link_kind
      );
    if (matched) {
      $("fwdRecipient").value = matched.address || "";
    } else if (c.callsign) {
      $("fwdRecipient").value = c.callsign;
    }
    evaluateForwardPreflight();
  }

  function evaluateForwardPreflight() {
    const env = state.envelopesById.get(state.forwardingEnvelopeId);
    const dstLink = state.linksById.get($("fwdLink").value);
    const preBox = $("fwdPreflight");
    clearNode(preBox);

    if (!env || !dstLink) {
      $("fwdConfirmBtn").disabled = true;
      return;
    }

    const caps = dstLink.capabilities;
    const srcLink = state.linksById.get(env.link_id);
    const rawMeta = env.raw_meta || {};
    let blocked = false;

    const addItem = (level, text) => {
      preBox.appendChild(
        el("div", { className: `preflight-item ${level}`, textContent: text })
      );
    };

    if (dstLink.link_id === env.link_id) {
      addItem("warn", "Warning: Target link is the same as source link.");
    }

    const hopInfo = parseLoopHop(env);
    if (hopInfo.hop + 1 > 3) {
      addItem("err", `Blocked: Hop count ${hopInfo.hop + 1} exceeds max relay limit (3).`);
      blocked = true;
    } else {
      addItem("ok", `Loop tag hop ${hopInfo.hop + 1} / 3 permitted.`);
    }

    let targetKind = String(env.kind || "text").toLowerCase();
    let candidateText = stripLoopPrefix(env.text || "");
    if (!caps.kinds.includes(targetKind)) {
      if (targetKind === "position" && caps.kinds.includes("text")) {
        const pos = extractPosition(env);
        candidateText = pos
          ? `POS ${pos.lat.toFixed(5)},${pos.lon.toFixed(5)}${
              pos.alt_m !== null ? ` alt=${pos.alt_m}m` : ""
            }${candidateText ? " " + candidateText : ""}`
          : candidateText;
        targetKind = "text";
        addItem("warn", `Position envelope will be converted to text for ${dstLink.link_id}.`);
      } else {
        addItem("err", `Blocked: ${dstLink.link_id} does not support kind "${targetKind}".`);
        blocked = true;
      }
    } else {
      addItem("ok", `Kind "${targetKind}" is supported by ${dstLink.link_id}.`);
    }

    const projectedBytes = utf8ByteLength(`[hl:00000000:${hopInfo.hop + 1}] ${candidateText}`);
    const truncWrap = $("fwdTruncateWrap");
    if (caps.max_text_bytes != null && projectedBytes > caps.max_text_bytes) {
      truncWrap.hidden = false;
      if ($("fwdTruncate").checked) {
        addItem(
          "warn",
          `Text (${projectedBytes} B) exceeds ${caps.max_text_bytes} B — will be truncated.`
        );
      } else {
        addItem(
          "err",
          `Exceeds ${caps.max_text_bytes} B UTF-8 limit (${projectedBytes} B). Check truncate to continue.`
        );
        blocked = true;
      }
    } else {
      truncWrap.hidden = true;
      $("fwdTruncate").checked = false;
      if (caps.max_text_bytes != null) {
        addItem("ok", `Payload fits byte budget (${projectedBytes} / ${caps.max_text_bytes} B).`);
      }
    }

    const declassifyWrap = $("fwdDeclassifyWrap");
    const isPart97 = caps.regulatory_domain === "amateur_part97";
    const isRawEncrypted = Boolean(rawMeta.raw_encrypted || rawMeta.encrypted_payload);
    const srcEncActive = Boolean(
      rawMeta.encryption_active ||
        (srcLink && srcLink.capabilities.encryption_active)
    );

    if (isPart97 && isRawEncrypted) {
      declassifyWrap.hidden = true;
      addItem("err", "HARD BLOCK: Raw encrypted payloads cannot be forwarded to Amateur Part-97.");
      blocked = true;
    } else if (isPart97 && srcEncActive) {
      declassifyWrap.hidden = false;
      if ($("fwdDeclassify").checked) {
        addItem("warn", "Part-97 declassification confirmed for plaintext from encrypted link.");
      } else {
        addItem("err", "Part-97 confirm required: source link uses active encryption.");
        blocked = true;
      }
    } else {
      declassifyWrap.hidden = true;
      $("fwdDeclassify").checked = false;
      addItem(
        "ok",
        isPart97 ? "Part-97 regulatory check passed." : `Domain: ${caps.regulatory_domain}.`
      );
    }

    $("fwdConfirmBtn").disabled = blocked;
  }

  async function submitForwardModal() {
    const id = state.forwardingEnvelopeId;
    if (!id) return;
    const dstLinkId = $("fwdLink").value;
    const errEl = $("fwdError");
    errEl.hidden = true;
    $("fwdConfirmBtn").disabled = true;

    try {
      const resp = await apiFetch(`/api/forward/${encodeURIComponent(id)}`, {
        method: "POST",
        json: {
          dst_link_id: dstLinkId,
          recipient: $("fwdRecipient").value.trim(),
          mode: $("fwdMode").value || "",
          truncate_text: $("fwdTruncate").checked,
          confirm_declassify_to_amateur: $("fwdDeclassify").checked,
          max_hops: 3,
        },
      });
      if (resp && resp.envelope) {
        upsertEnvelope(resp.envelope);
        renderTimeline({ forceBottom: true });
      } else {
        await loadState();
      }
      logEther("tx", `FWD ${id.slice(0, 8)} -> ${dstLinkId}`);
      $("forwardDialog").close();
    } catch (err) {
      const planErrors =
        err && err.data && err.data.plan && Array.isArray(err.data.plan.errors)
          ? err.data.plan.errors.filter(Boolean)
          : [];
      errEl.textContent = planErrors.length
        ? planErrors.join("; ")
        : (err && err.data && err.data.error) || err.message || "Forward failed";
      errEl.hidden = false;
      evaluateForwardPreflight();
    }
  }

  // ---------------------------------------------------------------------------
  // SSE Event Stream & Real-Time Updates
  // ---------------------------------------------------------------------------
  function closeSse() {
    if (eventSource) {
      eventSource.close();
      eventSource = null;
    }
    state.sseConnected = false;
  }

  function handleSsePayload(topicHint, rawEventData) {
    let parsed;
    try {
      parsed = JSON.parse(rawEventData);
    } catch (_err) {
      return;
    }
    if (!parsed || typeof parsed !== "object") return;

    const topic = parsed.topic || topicHint || "";
    const payload =
      "payload" in parsed && "topic" in parsed ? parsed.payload : parsed;

    if (
      topic === "audio_spectrum" ||
      topic === "audio.spectrum" ||
      topic === "adapter.audio_spectrum" ||
      topic === "rf_spectrum"
    ) {
      handleAudioSpectrum(payload);
      return;
    }

    if (
      topic === "sstv_scanline" ||
      topic === "adapter.sstv_scanline" ||
      topic === "sstv.scanline"
    ) {
      handleSstvScanline(payload);
      return;
    }

    if (
      topic === "envelope.rx" ||
      topic === "envelope.tx" ||
      topic === "envelope.updated" ||
      topic === "envelope"
    ) {
      const env = payload.envelope || payload;
      if (env && env.id) {
        const isNew = !state.envelopesById.has(env.id);
        clearMatchingLiveSstv(env);
        upsertEnvelope(env);
        if (String(env.direction || "").toLowerCase() === "rx") {
          notePeerFromEnvelope(env);
          renderPeersBar();
        }
        renderTimeline();
        if (String(env.kind || "").toLowerCase() === "position" || extractPosition(env)) {
          renderRadar();
        }
        if (isNew || topic === "envelope.rx" || topic === "envelope.tx") {
          const dir = String(env.direction || "rx").toLowerCase();
          const st = String(env.status || "").toLowerCase();
          const logCls =
            st === "failed" || st === "degraded" || st === "aborted"
              ? "drop"
              : dir === "tx"
                ? "tx"
                : "rx";
          logEther(logCls, `${dir.toUpperCase()} ${summarizeEnvelopeForLog(env)}`);
        }
      }
      return;
    }

    if (topic === "envelope.status" || topic === "envelope_status") {
      const id = payload.envelope_id || payload.id;
      const existing = id ? state.envelopesById.get(id) : null;
      const newStatus = String(payload.status || (existing && existing.status) || "").toLowerCase();
      if (existing) {
        existing.status = payload.status || existing.status;
        if (payload.rf_meta) {
          existing.rf_meta = Object.assign({}, existing.rf_meta, payload.rf_meta);
        }
        if (payload.raw_meta) {
          existing.raw_meta = Object.assign({}, existing.raw_meta, payload.raw_meta);
        }
        renderTimeline();
      } else {
        loadState().catch(() => {});
      }
      const cls =
        newStatus === "failed" || newStatus === "degraded" || newStatus === "aborted"
          ? "drop"
          : newStatus === "acked"
            ? "rx"
            : "sys";
      logEther(cls, `status ${(id || "?").slice(0, 8)} -> ${newStatus || "updated"}`);
      return;
    }

    if (topic === "peer" || topic === "peer.updated" || topic === "peer.seen") {
      if (payload.link_id || payload.address) {
        const idx = state.peers.findIndex(
          (p) => p.link_id === payload.link_id && p.address === payload.address
        );
        if (idx >= 0) {
          state.peers[idx] = Object.assign({}, state.peers[idx], payload);
        } else {
          state.peers.push(payload);
        }
        state.peers.sort((a, b) => (Number(b.last_seen) || 0) - (Number(a.last_seen) || 0));
        renderPeersBar();
        renderRadar();
        const label = payload.display_name || payload.address || "?";
        const snr = payload.snr_db != null ? ` (${payload.snr_db} dB)` : "";
        logEther("rx", `peer ${label}${snr} on ${payload.link_id || "?"}`);
      }
      return;
    }

    if (topic.startsWith("rig.") || topic === "rig_state") {
      const rg = payload.rig_group || "rig0";
      if (payload.rig_state || payload.freq_hz !== undefined) {
        state.rigs[rg] = Object.assign({}, state.rigs[rg] || {}, payload);
        renderRigControls();
        renderSpec();
        renderRigSwitchNotice(getSelectedComposerLink());
      } else {
        loadState().catch(() => {});
      }
      return;
    }

    if (topic === "link.state" || topic === "link.status" || topic === "link_status") {
      const lid = payload.link_id;
      if (lid && state.linksById.has(lid)) {
        const cur = state.linksById.get(lid);
        const prevMode = cur.mode;
        const prevStatus = cur.status;
        Object.assign(cur, payload);
        if (payload.capabilities) {
          cur.capabilities = normalizeCaps(payload.capabilities);
        }
        renderPeersBar();
        if ($("compLink").value === lid) {
          onComposerLinkChange();
        }
        if (cur.mode && cur.mode !== prevMode) {
          logEther("sys", `mode ${lid}: ${prevMode || "--"} -> ${cur.mode}`);
        } else if (cur.status !== prevStatus) {
          logEther("sys", `link ${lid}: ${prevStatus} -> ${cur.status}`);
        }
      } else {
        loadState().catch(() => {});
      }
      return;
    }

    if (topic === "relay_event" || topic === "relay.forwarded" || topic === "relay.blocked") {
      const action =
        payload.action || (topic === "relay.blocked" ? "blocked" : "forwarded");
      const entry = Object.assign({ action }, payload);
      if (!entry.audit_id || !state.relayAudit.some((r) => r.audit_id === entry.audit_id)) {
        state.relayAudit.unshift(entry);
        if (state.relayAudit.length > 50) {
          state.relayAudit.length = 50;
        }
      }
      const route = `${entry.src_link_id || "?"} -> ${entry.dst_link_id || "?"}`;
      const reason = entry.reason ? ` (${entry.reason})` : "";
      setComposerFeedback(`Relay ${action}: ${route}${reason}`, action === "blocked");
      logEther(action === "blocked" ? "drop" : "tx", `relay ${action}: ${route}${reason}`);
      return;
    }

    if (topic === "sandbox.impairments") {
      loadState().catch(() => {});
      return;
    }

    if (topic.startsWith("contact.") || topic === "system.resync_required" || topic === "resync_required") {
      loadState().catch(() => {});
    }
  }

  function connectSse() {
    closeSse();
    if (state.authRequired) return;

    const es = new EventSource(api("/api/events"));
    eventSource = es;

    es.addEventListener("open", () => {
      state.sseConnected = true;
      renderTopBar();
      logEther("sys", sseHasOpenedOnce ? "SSE reconnected" : "SSE stream connected");
      if (sseHasOpenedOnce) {
        loadState().catch(() => {});
      }
      sseHasOpenedOnce = true;
    });

    es.addEventListener("error", () => {
      if (state.sseConnected) {
        logEther("drop", "SSE disconnected — reconnecting...");
      }
      state.sseConnected = false;
      renderTopBar();
      fetch(api("/api/state"), { credentials: "same-origin" })
        .then((r) => {
          if (r.status === 401) {
            showAuthModal();
          }
        })
        .catch(() => {});
    });

    es.onmessage = (ev) => handleSsePayload("message", ev.data);

    const namedTopics = [
      "envelope",
      "envelope_status",
      "peer",
      "rig_state",
      "sstv_scanline",
      "audio_spectrum",
      "audio.spectrum",
      "adapter.audio_spectrum",
      "link_status",
      "relay_event",
      "resync_required",
      "envelope.rx",
      "envelope.tx",
      "envelope.status",
      "envelope.updated",
      "adapter.sstv_scanline",
      "sstv.scanline",
      "rig.state",
      "rig.status",
      "rig.freq",
      "rig.profile",
      "rig.ptt",
      "link.state",
      "link.status",
      "peer.seen",
      "peer.updated",
      "contact.created",
      "contact.updated",
      "contact.deleted",
      "sandbox.impairments",
      "relay.forwarded",
      "relay.blocked",
      "system.resync_required",
    ];
    for (const topic of namedTopics) {
      es.addEventListener(topic, (ev) => handleSsePayload(topic, ev.data));
    }
  }

  // ---------------------------------------------------------------------------
  // Master Render & Event Wiring
  // ---------------------------------------------------------------------------
  function renderAll() {
    renderTopBar();
    populateLinkDropdowns();
    populateContactDropdowns();
    renderPeersBar();
    renderContactBook();
    renderRadar();
    onComposerLinkChange();
    renderTimeline();
  }

  async function applyImpairments(payload, label) {
    try {
      const res = await apiFetch("/api/sandbox/impair", {
        method: "POST",
        json: payload,
      });
      state.impairments = (res && res.impairments) || Object.assign({}, state.impairments, payload);
      renderTopBar();
      setComposerFeedback(label || "Sandbox impairments updated.", false);
      const imp = state.impairments;
      logEther(
        isSandboxLossActive() ? "drop" : "sys",
        `sim channel: SNR=${imp.snr_db ?? "clean"}dB fade=${imp.fade_depth_db ?? 0}dB/${imp.fade_hz ?? 0}Hz drop=${imp.drop_pct ?? 0}%`
      );
    } catch (err) {
      setComposerFeedback(`Impairments error: ${err.message}`, true);
    }
  }

  function wireEvents() {
    $("exportAdifLink").href = api("/api/export/adif");
    $("themeBtn").addEventListener("click", cycleTheme);
    $("toggleDrawerBtn").addEventListener("click", () => toggleDrawer());
    $("clearFilterBtn").addEventListener("click", clearAllFilters);
    $("clearEtherBtn").addEventListener("click", () => clearNode($("ether")));

    // Header simulator loss reset pill
    $("simWarnBtn").addEventListener("click", () => {
      applyImpairments(CLEAN_IMPAIRMENTS, "Simulator impairments reset to clean.");
    });

    // Sandbox sliders live readouts
    $("impSnr").addEventListener("input", () => {
      $("impSnrVal").textContent = `${$("impSnr").value} dB`;
    });
    $("impFadeDepth").addEventListener("input", () => {
      $("impFadeDepthVal").textContent = `${$("impFadeDepth").value} dB`;
    });
    $("impFadeRate").addEventListener("input", () => {
      $("impFadeRateVal").textContent = `${Number($("impFadeRate").value).toFixed(1)} Hz`;
    });
    $("impDropPct").addEventListener("input", () => {
      $("impDropPctVal").textContent = `${$("impDropPct").value}%`;
    });

    $("impApplyBtn").addEventListener("click", () => {
      applyImpairments({
        snr_db: Number($("impSnr").value),
        fade_depth_db: Number($("impFadeDepth").value),
        fade_hz: Number($("impFadeRate").value),
        drop_pct: Number($("impDropPct").value),
      });
    });

    $("impResetBtn").addEventListener("click", () => {
      applyImpairments(CLEAN_IMPAIRMENTS, "Simulator impairments reset to clean.");
    });

    // 1-click Sim RX buttons
    $("simButtons").addEventListener("click", async (ev) => {
      const btn = ev.target.closest("button[data-sim]");
      if (!btn) return;
      const scenario = btn.dataset.sim;
      btn.disabled = true;
      try {
        await apiFetch("/api/sandbox/simulate", {
          method: "POST",
          json: { action: scenario },
        });
        setComposerFeedback(`Simulated ${scenario}.`, false);
        logEther("sys", `sim inject: ${scenario}`);
      } catch (err) {
        setComposerFeedback(`Sim error: ${err.message}`, true);
        logEther("drop", `sim error (${scenario}): ${err.message}`);
      } finally {
        btn.disabled = false;
      }
    });

    // Rig profile selector
    $("rigProfileSelect").addEventListener("change", async () => {
      const profileId = $("rigProfileSelect").value;
      if (!profileId) return;
      const rig = getPrimaryRig();
      const rigGroup = (rig && rig.rig_group) || "rig0";
      try {
        await apiFetch("/api/rig/profile", {
          method: "POST",
          json: { profile_id: profileId, rig_group: rigGroup },
        });
        logEther("sys", `rig profile switch: ${profileId}`);
        await loadState();
      } catch (err) {
        setComposerFeedback(`Rig profile error: ${err.message}`, true);
      }
    });

    // Inline frequency tune form
    $("freqTuneForm").addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const freqHz = parseFreqInput($("freqInput").value);
      if (!freqHz) {
        setComposerFeedback("Invalid frequency (use Hz, kHz, or MHz).", true);
        return;
      }
      const rig = getPrimaryRig();
      const rigGroup = (rig && rig.rig_group) || "rig0";
      try {
        await apiFetch("/api/rig/freq", {
          method: "POST",
          json: { freq_hz: freqHz, rig_group: rigGroup },
        });
        $("freqInput").value = "";
        logEther("sys", `rig tune: ${formatFreqHz(freqHz)}`);
        await loadState();
      } catch (err) {
        setComposerFeedback(`Tune error: ${err.message}`, true);
      }
    });

    // Hybrid Voice PTT controls
    if (!navigator.mediaDevices || !navigator.mediaDevices.getUserMedia) {
      $("mobRec").hidden = false;
    }
    $("rec").addEventListener("contextmenu", (e) => e.preventDefault());
    $("rec").addEventListener("pointerdown", (e) => {
      e.preventDefault();
      if ($("rec").disabled) return;
      if (pttLatched || (pttRecorder && pttRecorder.state === "recording")) {
        stopPttRecording(true);
        return;
      }
      pttDownAt = Date.now();
      try {
        e.target.setPointerCapture(e.pointerId);
      } catch (_err) {
        // Ignore pointer capture errors on unsupported devices.
      }
      startPttRecording();
    });
    $("rec").addEventListener("pointerup", () => {
      if (!pttRecorder || pttRecorder.state !== "recording") return;
      if (Date.now() - pttDownAt < 320) {
        pttLatched = true;
        $("rec").textContent = "Recording Locked \u2014 Tap to Send";
        setPttNote("Locked — tap button again to transmit, or Cancel.");
      } else {
        stopPttRecording(true);
      }
    });
    $("rec").addEventListener("pointercancel", () => {
      if (pttRecorder && pttRecorder.state === "recording") {
        stopPttRecording(false);
      }
    });
    $("recCancelBtn").addEventListener("click", () => stopPttRecording(false));

    window.addEventListener("keydown", (e) => {
      if (e.code === "Escape" && pttRecorder && pttRecorder.state === "recording") {
        stopPttRecording(false);
        return;
      }
      if (
        e.code === "Space" &&
        !e.repeat &&
        !["INPUT", "TEXTAREA", "SELECT", "BUTTON"].includes(e.target.tagName)
      ) {
        e.preventDefault();
        startPttRecording();
      }
    });
    window.addEventListener("keyup", (e) => {
      if (
        e.code === "Space" &&
        pttRecorder &&
        pttRecorder.state === "recording" &&
        !pttLatched &&
        !["INPUT", "TEXTAREA", "SELECT", "BUTTON"].includes(e.target.tagName)
      ) {
        stopPttRecording(true);
      }
    });

    $("mobAudio").addEventListener("change", async () => {
      const f = $("mobAudio").files && $("mobAudio").files[0];
      if (!f) return;
      await uploadVoiceBlob(f, f.name || "phone.m4a");
      $("mobAudio").value = "";
    });

    $("compVoiceFile").addEventListener("change", async () => {
      const f = $("compVoiceFile").files && $("compVoiceFile").files[0];
      if (!f) return;
      $("compVoiceInfo").textContent = `${f.name} (${formatBytes(f.size)})`;
      await uploadVoiceBlob(f, f.name);
      $("compVoiceFile").value = "";
    });

    // Contact editor
    $("toggleContactFormBtn").addEventListener("click", () => {
      $("contactEditor").hidden = !$("contactEditor").hidden;
    });
    $("ceCancelBtn").addEventListener("click", () => {
      $("contactEditor").hidden = true;
    });
    $("contactEditor").addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const displayName = $("ceName").value.trim();
      if (!displayName) return;
      const addr = $("ceAddress").value.trim();
      const endpoints = addr
        ? [
            {
              scheme: $("ceScheme").value,
              address: addr,
              link_id: $("ceLinkId").value || null,
            },
          ]
        : [];
      try {
        await apiFetch("/api/contacts", {
          method: "POST",
          json: {
            display_name: displayName,
            callsign: $("ceCallsign").value.trim() || null,
            preferred_link_id: $("cePreferredLink").value || null,
            notes: $("ceNotes").value.trim(),
            endpoints,
          },
        });
        $("contactEditor").reset();
        $("contactEditor").hidden = true;
        logEther("sys", `contact saved: ${displayName}`);
        await loadState();
      } catch (err) {
        setComposerFeedback(`Contact save error: ${err.message}`, true);
      }
    });

    // Traffic feed controls
    $("timelineSearch").addEventListener("input", () => {
      state.searchQuery = $("timelineSearch").value;
      renderTimeline();
    });
    $("refreshBtn").addEventListener("click", () => {
      loadState().catch(() => {});
    });
    $("jumpLatestBtn").addEventListener("click", () => {
      const feed = $("timeline");
      feed.scrollTop = feed.scrollHeight;
      $("jumpLatestBtn").hidden = true;
    });
    $("timeline").addEventListener("scroll", () => {
      const feed = $("timeline");
      const dist = feed.scrollHeight - feed.scrollTop - feed.clientHeight;
      $("jumpLatestBtn").hidden = dist < 80;
    });

    // Composer controls
    $("compContact").addEventListener("change", onComposerContactChange);
    $("compLink").addEventListener("change", onComposerLinkChange);
    $("compMode").addEventListener("change", async () => {
      const link = getSelectedComposerLink();
      if (!link) return;
      const prevMode = link.mode;
      const mode = $("compMode").value;
      try {
        const res = await apiFetch(`/api/links/${encodeURIComponent(link.link_id)}/mode`, {
          method: "POST",
          json: { mode },
        });
        link.mode = mode;
        if (res && res.capabilities) {
          link.capabilities = normalizeCaps(res.capabilities);
        }
        logEther("sys", `mode ${link.link_id}: ${prevMode || "--"} -> ${mode}`);
        onComposerLinkChange();
      } catch (err) {
        setComposerFeedback(`Mode error: ${err.message}`, true);
      }
    });

    $("kindTabs").addEventListener("click", (ev) => {
      const btn = ev.target.closest("button[data-kind]");
      if (!btn || btn.disabled) return;
      setComposerKind(btn.dataset.kind);
    });

    $("compText").addEventListener("input", updateComposerByteCounter);
    $("compText").addEventListener("keydown", (ev) => {
      if ((ev.ctrlKey || ev.metaKey) && ev.key === "Enter") {
        ev.preventDefault();
        sendComposerMessage();
      }
    });
    $("compImageCaption").addEventListener("input", updateComposerByteCounter);

    $("compImagePickBtn").addEventListener("click", () => $("compImageFile").click());
    $("compImageFile").addEventListener("change", () => {
      const f = $("compImageFile").files && $("compImageFile").files[0];
      state.composerImageFile = f || null;
      $("compImageFileName").textContent = f
        ? `${f.name} (${formatBytes(f.size)})`
        : "No image selected (SSTV sends test pattern if empty)";
      const isImg = isImageFile(f);
      $("compImageShrinkBtn").hidden = !isImg;
      $("compImageShrinkStatus").hidden = !isImg;
      $("compImageShrinkStatus").textContent = isImg ? `Size: ${formatKb(f.size)} KB` : "";
      updateImagePreviewDims();
    });
    $("compImageShrinkBtn").addEventListener("click", () => handleShrinkComposerImage("image"));

    $("compFilePickBtn").addEventListener("click", () => $("compFileInput").click());
    $("compFileInput").addEventListener("change", () => {
      const f = $("compFileInput").files && $("compFileInput").files[0];
      state.composerFile = f || null;
      $("compFileInfo").textContent = f
        ? `${f.name} (${formatBytes(f.size)})`
        : "No file selected";
      const isImg = isImageFile(f);
      $("compFileShrinkBtn").hidden = !isImg;
      $("compFileShrinkStatus").hidden = !isImg;
      $("compFileShrinkStatus").textContent = isImg ? `Size: ${formatKb(f.size)} KB` : "";
      updateFileImagePreview();
    });
    $("compFileShrinkBtn").addEventListener("click", () => handleShrinkComposerImage("file"));

    $("compLat").addEventListener("input", updatePositionGridPreview);
    $("compLon").addEventListener("input", updatePositionGridPreview);
    $("compStationPosBtn").addEventListener("click", () => {
      if (state.station.latitude != null && state.station.longitude != null) {
        $("compLat").value = String(state.station.latitude);
        $("compLon").value = String(state.station.longitude);
        updatePositionGridPreview();
      } else {
        setComposerFeedback("No station latitude/longitude configured.", true);
      }
    });
    $("compGpsBtn").addEventListener("click", () => {
      if (!navigator.geolocation) {
        setComposerFeedback("Browser geolocation unavailable.", true);
        return;
      }
      navigator.geolocation.getCurrentPosition(
        (pos) => {
          $("compLat").value = pos.coords.latitude.toFixed(5);
          $("compLon").value = pos.coords.longitude.toFixed(5);
          if (pos.coords.altitude != null) {
            $("compAlt").value = String(Math.round(pos.coords.altitude));
          }
          updatePositionGridPreview();
        },
        (err) => {
          setComposerFeedback(`GPS error: ${err.message}`, true);
        }
      );
    });

    $("compSendBtn").addEventListener("click", sendComposerMessage);

    // Tactical quick macros & ICS-213 modal
    $("macroBar").addEventListener("click", (ev) => {
      const btn = ev.target.closest("button[data-macro]");
      if (!btn || btn.disabled) return;
      sendQuickMacro(btn.dataset.macro, btn);
    });
    $("ics213OpenBtn").addEventListener("click", openIcs213Modal);
    $("ics213CloseBtn").addEventListener("click", () => $("ics213Dialog").close());
    $("ics213CancelBtn").addEventListener("click", () => $("ics213Dialog").close());
    $("ics213Form").addEventListener("submit", submitIcs213Form);

    // Live FastBW slow-scan video controls
    $("compVideoStartBtn").addEventListener("click", startFastbwVideo);
    $("compVideoStopBtn").addEventListener("click", () => stopFastbwVideo());

    // Forward dialog
    $("fwdCloseBtn").addEventListener("click", () => $("forwardDialog").close());
    $("fwdCancelBtn").addEventListener("click", () => $("forwardDialog").close());
    $("fwdLink").addEventListener("change", onForwardLinkChange);
    $("fwdContact").addEventListener("change", onForwardContactChange);
    $("fwdTruncate").addEventListener("change", evaluateForwardPreflight);
    $("fwdDeclassify").addEventListener("change", evaluateForwardPreflight);
    $("fwdConfirmBtn").addEventListener("click", submitForwardModal);

    // Auth dialog
    $("authForm").addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const token = $("authTokenInput").value.trim();
      if (!token) return;
      const errEl = $("authError");
      errEl.hidden = true;
      try {
        await apiFetch("/api/auth/login", {
          method: "POST",
          json: { token, pin: token },
        });
        state.authRequired = false;
        $("authTokenInput").value = "";
        $("authDialog").close();
        await loadState();
        connectSse();
      } catch (err) {
        errEl.textContent = err.message || "Invalid credentials";
        errEl.hidden = false;
      }
    });

    window.addEventListener("beforeunload", () => {
      if (fastbwStreaming) {
        stopFastbwVideo("Stopped");
      }
      releaseMediaResources();
    });
  }

  // ---------------------------------------------------------------------------
  // Bootstrap
  // ---------------------------------------------------------------------------
  async function init() {
    let savedTheme = "dusk";
    try {
      savedTheme = localStorage.getItem(THEME_STORAGE_KEY) || "dusk";
    } catch (_err) {
      // Ignore storage failures.
    }
    applyTheme(savedTheme);
    wireEvents();
    renderRadar();
    setInterval(renderPeersList, 5000);

    try {
      await loadState();
      logEther(
        "sys",
        `station ${ownStationCall()} up (${state.links.length} link${state.links.length === 1 ? "" : "s"}${state.sandbox ? ", sandbox" : ""})`
      );
      connectSse();
    } catch (err) {
      if (!(err instanceof AuthRequiredError)) {
        setComposerFeedback(`Initial load failed: ${err.message}`, true);
        logEther("drop", `initial load failed: ${err.message}`);
        connectSse();
      }
    }
  }

  document.addEventListener("DOMContentLoaded", init);
})();
