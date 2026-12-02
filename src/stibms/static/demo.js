const $ = s => document.querySelector(s), form = $("#q");
const fmt = (x, d = 1) => x == null ? "–" : x.toFixed(d);
const esc = s => String(s).replace(/[&<>"]/g, c => "&#" + c.charCodeAt(0) + ";");
const SPEED = [[10, "#7f0000", "under 10"], [20, "#e8432e", "10 to 20"], [30, "#f5a300", "20 to 30"], [1e9, "#1a9850", "over 30 km/h"]];
const CHANGE = {shorter: ["#1565c0", "less time after"], longer: ["#d7301f", "more time after"], not_detected: ["#555555", "no change detected"]};
// where the time goes, period A: the order is the precedence of the backend's split
const PART = {stop: ["#8e6cc0", "stop area"], regulation: ["#e0a100", "scheduled waiting (terminus, regulation)"], slow: ["#c62828", "slow spot"], moving: ["#5f6b7a", "other"]};
const part = s => s.stop_zone ? "stop" : s.reg || s.term ? "regulation" : s.slow ? "slow" : "moving";
let data, sel, fitted, view = "time", seq = 0;
const map = L.map("map", {zoomSnap: .25}).setView([50.87, 4.33], 13);
L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {attribution: "© OpenStreetMap", maxZoom: 19}).addTo(map);
const layer = L.layerGroup().addTo(map);

fetch("/api/lines").then(r => r.json()).then(j => {
  form.line.innerHTML = j.lines.filter(l => l.mode !== "metro" && l.available)
    .map(l => `<option ${l.line === "9" ? "selected" : ""}>${esc(l.line)}</option>`).join("");
});

async function load(keep) {
  const f = form, n = ++seq;
  const p = new URLSearchParams({line: f.line.value, a: `${f.a1.value}..${f.a2.value}`, b: `${f.b1.value}..${f.b2.value}`, target: $("#target").value / 100});
  $("#count").textContent = "Computing…";
  const r = await fetch("/api/readable?" + p), j = await r.json().catch(() => ({}));
  if (n !== seq) return;
  if (!r.ok) { $("#count").textContent = typeof j.detail === "string" ? j.detail : "Request failed."; return; }
  const old = keep && sel ? sel.x0 + sel.len / 2 : null;
  data = j; const cur = $("#dir").value;
  $("#dir").innerHTML = j.dirs.map((d, i) => `<option value="${i}">to ${esc(d.terminus)}</option>`).join("");
  if (keep && cur) $("#dir").value = cur; else fitted = false;
  sel = old == null ? null : dir().segments.find(s => old >= s.x0 && old < s.x0 + s.len);
  draw();
}
const dir = () => data.dirs[$("#dir").value || 0];
const unread = s => view === "time" ? s.a.time == null || (s.level === 2 && !s.stop_zone)
  : s.level === 2 || s.a.time == null || (view !== "a" && (!s.b || s.b.time == null));
function colour(s) {
  if (view === "time") return PART[part(s)][0];
  if (view === "change") return (CHANGE[s.verdict] || ["#777"])[0];
  const kmh = 3.6 * s.len / s[view].time;
  return SPEED.find(c => kmh < c[0])[1];
}
function draw() {
  $("#legend").innerHTML = (view === "time" ? Object.values(PART) : view === "change" ? Object.values(CHANGE) : SPEED.map(c => [c[1], c[2]]))
    .map(c => `<span><i style="background:${c[0]}"></i>${c[1]}</span>`).join("") + `<span><i style="border-top:3px dashed #777;height:0"></i>data cannot tell</span>`;
  if (!data) return;
  const d = dir(); layer.clearLayers();
  const all = [];
  d.segments.forEach((s, i) => {
    const ll = s.path.map(p => [p[1], p[0]]); all.push(...ll);
    const u = unread(s), quiet = (view === "change" && s.verdict === "not_detected") || (view === "time" && part(s) === "moving");
    if (s === sel) L.polyline(ll, {color: "#000", weight: 15, opacity: .25, interactive: false}).addTo(layer);
    L.polyline(ll, {color: u ? "#777" : colour(s), weight: u ? 3 : quiet ? 3 : 8, dashArray: u ? "3 6" : null, opacity: 1, lineCap: "butt"}).on("click", () => pick(s)).addTo(layer);
    if (i) L.circleMarker(ll[0], {radius: view === "a" || view === "b" ? 3 : 1.8, color: "#111", weight: 1, fillOpacity: 1, fillColor: "#fff", interactive: false}).addTo(layer);
  });
  if (!fitted) { map.fitBounds(all, {padding: [20, 20]}); fitted = true; }
  const read = d.segments.filter(s => s.level < 2);
  const med = read.map(s => s.len).sort((a, b) => a - b)[read.length >> 1];
  $("#count").textContent = `${read.length} segments, median ${fmt(med, 0)} m; ${d.days[0]} days before, ${d.days[1]} after.`;
  const top = view === "time" ? spots(d) : read.filter(s => (s.verdict === "shorter" || s.verdict === "longer") && !s.reg && !s.term)
    .sort((a, b) => Math.abs(b.b.time - b.a.time) - Math.abs(a.b.time - a.a.time)).slice(0, 10).map(s => ({s}));
  $("#rankname").textContent = view === "time" ? "Slow spots between stops" : "Largest changes";
  $("#rankhead").innerHTML = view === "time" ? "<tr><th>Between</th><th>m</th><th>Time</th><th>× typical</th></tr>" : "<tr><th>Between</th><th>m</th><th>Before</th><th>After</th></tr>";
  $("#rank").innerHTML = top.map((t, i) => { const s = t.s; return `<tr data-i="${i}" tabindex="0"><td>${esc(s.from)} – ${esc(s.to)}${s.stop_zone ? " (stop)" : ""}</td>` + (view === "time"
    ? `<td>${fmt(t.len, 0)}</td><td><b>${fmt(t.time, 0)} s</b></td><td>${fmt(t.time * 30 / t.len / d.typical)}</td></tr>`
    : `<td>${fmt(s.len, 0)}</td><td>${fmt(s.a.time)} s</td><td style="color:${CHANGE[s.verdict][0]}"><b>${fmt(s.b.time)} s</b></td></tr>`); }).join("");
  for (const tr of $("#rank").children) tr.onclick = tr.onkeydown = e => { if (e.type === "click" || e.key === "Enter") { const s = top[tr.dataset.i].s; map.setView(s.path[0].slice().reverse(), 17); pick(s); } };
  split(d);
  detail();
}
function pick(s) { sel = s; draw(); }
// adjacent slow segments are one spot, shown by its slowest segment; ranked by the time above the typical pace
function spots(d) {
  const out = []; let last;
  d.segments.forEach((s, i) => {
    if (part(s) !== "slow") return;
    if (last && last.end === i - 1) { last.end = i; last.len += s.len; last.time += s.a.time; if (s.a.time / s.len > last.s.a.time / last.s.len) last.s = s; }
    else out.push(last = {s, end: i, len: s.len, time: s.a.time});
  });
  return out.sort((a, b) => (b.time - d.typical * b.len / 30) - (a.time - d.typical * a.len / 30));
}
function split(d) {
  if (view !== "time") { $("#split").innerHTML = ""; return; }
  const total = Object.values(d.split).reduce((a, b) => a + b, 0), keys = Object.keys(PART).filter(k => d.split[k] > 0);
  $("#split").innerHTML = `<h2>${fmt(total / 60, 0)} minutes per vehicle, terminal sections left out</h2><div class="split">` +
    keys.map(k => `<i style="width:${100 * d.split[k] / total}%;background:${PART[k][0]}"></i>`).join("") + "</div><table>" +
    keys.map(k => `<tr><td><i style="background:${PART[k][0]}"></i>${PART[k][1]}</td><td>${fmt(d.split[k] / 60)} min</td><td>${fmt(100 * d.split[k] / total, 0)} %</td></tr>`).join("") + "</table>";
}
function detail() {
  const el = $("#detail"), d = dir(), s = sel;
  if (!s) { el.innerHTML = "<p class='muted'>Click a segment.</p>"; return; }
  const head = `<h2>${esc(s.from)} → ${esc(s.to)}</h2><p class="muted">${fmt(s.len, 0)} m${s.stop_zone ? ", stop zone" : ""}</p>`;
  if (view === "time" && !unread(s)) {
    el.innerHTML = head + `<p><span class="big">${fmt(s.a.time)} s</span> ± ${fmt((d.q ? d.q[0] : 1.96) * s.a.se_time)} s per vehicle, ${PART[part(s)][1]}.<br>
      ${fmt(s.a.time * 30 / s.len)} s per 30 m, against a typical ${fmt(d.typical)} s between stops.</p>`; return; }
  if (s.level === 2 || s.a.time == null) { el.innerHTML = head + "<p>The data cannot give this segment at the accepted error. Accept a larger error or add days.</p><br>"; return; }
  const words = {shorter: "Vehicles spend less time here after.", longer: "Vehicles spend more time here after.", not_detected: "No change detected. A smaller change may still exist.", too_few_days: `Too few days for a verdict (${data.min_days} needed in each period).`};
  const row = (name, v, n, q) => `<tr><td>${name}</td><td>${v && v.time != null ? `${fmt(v.time)} ± ${fmt(q * v.se_time)} s` : "–"}</td><td>${v && v.time ? fmt(3.6 * s.len / v.time) : "–"}</td><td>${n}</td></tr>`;
  el.innerHTML = head + `<table><tr><th></th><th>Time per vehicle (95 %)</th><th>km/h</th><th>Days</th></tr>${row("Before", s.a, d.days[0], d.q ? d.q[0] : 1.96)}${row("After", s.b, d.days[1], d.q ? d.q[1] : 1.96)}</table>
  <div class="verdict" style="border-color:${(CHANGE[s.verdict] || ["#777"])[0]}">${words[s.verdict] || "No data on this segment after."}</div>`;
}
form.onsubmit = e => { e.preventDefault(); sel = null; load(false); };
$("#dir").onchange = () => { sel = null; fitted = false; draw(); };
for (const b of document.querySelectorAll(".views button")) b.onclick = () => {
  view = b.dataset.view;
  for (const o of document.querySelectorAll(".views button")) o.setAttribute("aria-pressed", o === b);
  draw();
};
let timer;
$("#target").oninput = e => { $("#tv").textContent = `±${e.target.value} %`; clearTimeout(timer); if (data) timer = setTimeout(() => load(true), 250); };
draw();
