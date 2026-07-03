const $ = (id) => document.getElementById(id);
let ws = null;
let presets = [];

async function api(method, path, body) {
  const opt = { method, headers: {}, credentials: "same-origin" };
  if (body !== undefined) { opt.headers["Content-Type"] = "application/json"; opt.body = JSON.stringify(body); }
  const r = await fetch(path, opt);
  let data = null;
  try { data = await r.json(); } catch (e) {}
  if (!r.ok) throw new Error((data && data.error) || ("HTTP " + r.status));
  return data;
}

function toast(msg) {
  const t = $("toast"); t.textContent = msg; t.classList.add("show");
  setTimeout(() => t.classList.remove("show"), 2200);
}

function fmtUptime(s) {
  if (!s) return "N/A";
  const h = Math.floor(s/3600), m = Math.floor((s%3600)/60), sec = s%60;
  return (h? h+"h ":"") + (h||m? m+"m ":"") + sec + "s";
}
function fmtBitrate(k) { return k>0 ? (k>=1000 ? (k/1000).toFixed(1)+" Mbps" : k+" kbps") : "N/A"; }

// reveal toggles for sensitive fields
function setRevealed(btn, revealed) {
  const field = $(btn.dataset.reveal);
  if (!field) return;
  const noun = btn.dataset.revealLabel || "value";
  btn.setAttribute("aria-pressed", revealed ? "true" : "false");
  btn.setAttribute("aria-label", (revealed ? "Hide " : "Show ") + noun);
  btn.title = revealed ? "Hide" : "Show";
  if (btn.dataset.revealMode === "password") {
    field.type = revealed ? "text" : "password";
  } else {
    const cover = field.parentElement.querySelector(".field-cover");
    if (cover) cover.classList.toggle("show", !revealed);
  }
}
function resetReveals() {
  document.querySelectorAll("[data-reveal]").forEach(b => setRevealed(b, false));
}
document.querySelectorAll("[data-reveal]").forEach(b => {
  setRevealed(b, false);
  b.addEventListener("click", () => setRevealed(b, b.getAttribute("aria-pressed") !== "true"));
});

// auth
let mode = "login";
async function boot() {
  let s;
  try { s = await api("GET", "/api/session"); }
  catch (e) { s = { authenticated:false, needs_setup:true }; }
  if (s.authenticated) { showApp(); return; }
  mode = s.needs_setup ? "setup" : "login";
  $("auth").classList.remove("hidden");
  $("app").classList.add("hidden");
  $("authSub").textContent = mode === "setup"
    ? "Welcome! Set an admin password to get started." : "Sign in to your dashboard.";
  $("authBtn").textContent = mode === "setup" ? "Create password" : "Sign in";
  $("confirmWrap").classList.toggle("hidden", mode !== "setup");
  $("pw").value = ""; $("pw2").value=""; $("setupToken").value="";
}

$("authForm").addEventListener("submit", async (e) => {
  e.preventDefault();
  $("authErr").classList.add("hidden");
  const pw = $("pw").value;
  try {
    if (mode === "setup") {
      if (pw.length < 8) throw new Error("Password must be at least 8 characters.");
      if (pw !== $("pw2").value) throw new Error("Passwords do not match.");
      if (!$("setupToken").value.trim()) throw new Error("Setup token is required.");
      await api("POST", "/api/setup", { token: $("setupToken").value, password: pw });
    } else {
      await api("POST", "/api/login", { password: pw });
    }
    showApp();
  } catch (err) {
    $("authErr").textContent = err.message; $("authErr").classList.remove("hidden");
  }
});

$("logoutBtn").addEventListener("click", async () => {
  try { await api("POST", "/api/logout"); } catch (e) {}
  if (ws) { ws.close(); ws = null; }
  boot();
});

// dashboard
async function showApp() {
  $("auth").classList.add("hidden");
  $("app").classList.remove("hidden");
  await loadState();
  connectWS();
}

async function loadState() {
  const st = await api("GET", "/api/state");
  presets = st.presets || [];
  const host = location.hostname || "<this-host>";
  $("ingestUrl").value = "rtmp://" + host + ":" + st.ingest.port + "/" + st.ingest.app;
  $("ingestKey").value = st.ingest.key;
  $("allowEnabled").checked = st.ingest.allowlist_enabled;
  $("allowList").value = (st.ingest.allowlist || []).join("\n");
  const sel = $("preset"); sel.innerHTML = "";
  presets.forEach(p => {
    const o = document.createElement("option");
    o.value = p.id; o.textContent = p.name; sel.appendChild(o);
  });
  applyPreset();
  resetReveals();
  renderStatus(st.status);
}

function applyPreset() {
  const id = $("preset").value;
  const p = presets.find(x => x.id === id);
  if (!p) return;
  if (p.url) $("o-url").value = p.url;
  $("presetNote").textContent = p.note || "";
  if (p.id !== "custom" && !$("o-name").value) $("o-name").value = p.name;
}
$("preset").addEventListener("change", applyPreset);

function connectWS() {
  const proto = location.protocol === "https:" ? "wss" : "ws";
  ws = new WebSocket(proto + "://" + location.host + "/ws");
  ws.onmessage = (ev) => { try { renderStatus(JSON.parse(ev.data)); } catch (e) {} };
  ws.onclose = () => { setTimeout(() => { if ($("app").classList.contains("hidden")===false) connectWS(); }, 2000); };
}

function badge(state) {
  const map = { live:"badge-live", connecting:"badge-connecting", retrying:"badge-retrying",
                idle:"badge-idle", disabled:"badge-disabled" };
  return map[state] || "badge-idle";
}

function renderStatus(status) {
  if (!status) return;
  const ing = status.ingest;
  $("ingestPill").className = "pill " + badge(ing.live ? "live" : "idle");
  $("ingestPill").innerHTML = '<span class="dot s-'+(ing.live?"live":"idle")+'"></span>' + (ing.live ? "live" : "idle");
  $("st-state").textContent = ing.live ? "live" : "idle";
  $("st-bitrate").textContent = fmtBitrate(ing.bitrate_kbps);
  $("st-uptime").textContent = ing.live ? fmtUptime(ing.uptime_secs) : "N/A";
  $("st-client").textContent = ing.client_addr || "N/A";
  $("st-video").textContent = ing.video || "N/A";

  const wrap = $("outputs");
  const outs = status.outputs || [];
  $("noOutputs").classList.toggle("hidden", outs.length !== 0);
  wrap.innerHTML = "";
  outs.forEach(o => wrap.appendChild(renderOutput(o)));
}

function renderOutput(o) {
  const el = document.createElement("div");
  el.className = "out";
  const st = o.enabled ? o.state : "disabled";
  el.innerHTML = `
    <div class="top">
      <div>
        <div class="name">${esc(o.name)} <span class="pill ${badge(st)}"><span class="dot s-${st}"></span>${st}</span></div>
        <div class="url muted mono">${esc(o.url)} &nbsp;·&nbsp; key ${esc(o.key_hint||"N/A")}</div>
      </div>
      <div class="inline">
        <label class="toggle"><input type="checkbox" ${o.enabled?"checked":""} data-toggle="${o.id}"><span class="slider"></span></label>
        <button class="ghost small" data-edit="${o.id}">Edit</button>
        <button class="danger small" data-del="${o.id}">Remove</button>
      </div>
    </div>
    <div class="stats">
      <div>Bitrate <b>${fmtBitrate(o.bitrate_kbps)}</b></div>
      <div>Uptime <b>${o.state==="live"?fmtUptime(o.uptime_secs):"N/A"}</b></div>
      <div>Dropped <b>${o.dropped_frames}</b></div>
      <div>Reconnects <b>${o.reconnects}</b></div>
    </div>
    ${o.last_error ? `<div class="err">⚠ ${esc(o.last_error)}</div>` : ""}
  `;
  el.querySelector("[data-toggle]").addEventListener("change", async (e) => {
    try { await api("POST", `/api/outputs/${o.id}/toggle`, { enabled: e.target.checked }); }
    catch (err) { toast(err.message); e.target.checked = !e.target.checked; }
  });
  el.querySelector("[data-del]").addEventListener("click", async () => {
    if (!confirm(`Remove "${o.name}"?`)) return;
    try { await api("DELETE", `/api/outputs/${o.id}`); toast("Removed"); } catch (err) { toast(err.message); }
  });
  el.querySelector("[data-edit]").addEventListener("click", () => editOutput(o));
  return el;
}

async function editOutput(o) {
  const name = prompt("Name:", o.name); if (name === null) return;
  const url = prompt("Server URL:", o.url); if (url === null) return;
  const key = prompt("Stream key (leave blank to keep current):", ""); if (key === null) return;
  const body = { name, url };
  if (key !== "") body.key = key;
  try { await api("PUT", `/api/outputs/${o.id}`, body); toast("Updated"); }
  catch (err) { toast(err.message); }
}

$("addOutput").addEventListener("click", async () => {
  const body = {
    name: $("o-name").value.trim(),
    url: $("o-url").value.trim(),
    key: $("o-key").value.trim(),
    preset: $("preset").value,
    enabled: $("o-enabled").checked,
  };
  try {
    await api("POST", "/api/outputs", body);
    toast("Destination added");
    $("o-name").value=""; $("o-key").value="";
    const keyReveal = document.querySelector('[data-reveal="o-key"]');
    if (keyReveal) setRevealed(keyReveal, false);
  } catch (err) { toast(err.message); }
});

$("saveIngest").addEventListener("click", async () => {
  const list = $("allowList").value.split("\n").map(s=>s.trim()).filter(Boolean);
  try {
    await api("PUT", "/api/ingest", {
      allowlist_enabled: $("allowEnabled").checked,
      allowlist: list,
    });
    toast("Ingest settings saved");
  } catch (err) { toast(err.message); }
});

$("regenKey").addEventListener("click", async () => {
  if (!confirm("Regenerate the ingest key? OBS will need the new key.")) return;
  try { await api("PUT", "/api/ingest", { regenerate_key: true }); await loadState(); toast("New ingest key generated"); }
  catch (err) { toast(err.message); }
});

document.querySelectorAll(".copy").forEach(b => b.addEventListener("click", () => {
  const v = $(b.dataset.copy).value;
  navigator.clipboard?.writeText(v).then(()=>toast("Copied")).catch(()=>toast("Copy failed"));
}));

function esc(s) { return String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c])); }

boot();
