"""Figure 1: tram 9 around avenue de Jette, before / after. Data: fig1_data.json (/api/readable, target 0.1)."""
import json, math, urllib.parse, urllib.request
import numpy as np, matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

d = json.load(open("fig1_data.json"))["dirs"][0]
LINKS = [("Simonis", "Broustin"), ("Broustin", "Miroir"), ("Miroir", "Bruxellois")]
seg = [s for s in d["segments"] if (s["from"], s["to"]) in LINKS]
x0 = min(s["x0"] for s in seg)
BLUE, RED, GREY, INK = "#1565c0", "#c62828", "#8a8a8a", "#111111"
plt.rcParams.update({"font.family": "serif", "font.serif": ["Nimbus Roman", "Liberation Serif"], "font.size": 8,
                     "mathtext.fontset": "stix", "pdf.fonttype": 42, "axes.linewidth": .6})
fig = plt.figure(figsize=(7.16, 2.55))
am = fig.add_axes([0.0, 0.02, 0.25, 0.9])
ax = fig.add_axes([0.325, 0.2, 0.67, 0.66])

# map: unlabelled light basemap, Web Mercator pixels
Z = 17
def px(lon, lat):
    n = 256 * 2 ** Z
    return (lon + 180) / 360 * n, (1 - math.asinh(math.tan(math.radians(lat))) / math.pi) / 2 * n
pts = np.array([px(*p) for s in seg for p in s["path"]])
cx, cy = (pts.min(0) + pts.max(0)) / 2
h = np.ptp(pts[:, 1]) * 1.16
w = h * (0.25 * 7.16) / (0.9 * 2.55)
w = max(w, np.ptp(pts[:, 0]) * 1.25); h = w * (0.9 * 2.55) / (0.25 * 7.16)
def lonlat(x, y):
    n = 256 * 2 ** Z
    return x / n * 360 - 180, math.degrees(math.atan(math.sinh(math.pi * (1 - 2 * y / n))))
W, N = lonlat(cx - w / 2, cy - h / 2); E_, S_ = lonlat(cx + w / 2, cy + h / 2)
try:
    streets = json.load(open("fig1_streets.json"))
except FileNotFoundError:
    q = f'[out:json][timeout:60];way["highway"~"^(primary|secondary|tertiary|residential|unclassified|living_street|trunk|motorway|pedestrian)"]({S_},{W},{N},{E_});out geom;'
    req = urllib.request.Request("https://overpass-api.de/api/interpreter", data=urllib.parse.urlencode({"data": q}).encode(),
                                 headers={"User-Agent": "figure-script"})
    streets = json.load(urllib.request.urlopen(req, timeout=90))
    json.dump(streets, open("fig1_streets.json", "w"))
for way in streets["elements"]:
    q = np.array([px(p["lon"], p["lat"]) for p in way["geometry"]])
    major = way["tags"]["highway"] in ("primary", "secondary", "tertiary", "trunk", "motorway")
    am.plot(q[:, 0], q[:, 1], color="#cfcfcf" if major else "#dedede", lw=1.8 if major else .7, solid_capstyle="round", zorder=0)
am.set_xlim(cx - w / 2, cx + w / 2); am.set_ylim(cy + h / 2, cy - h / 2); am.set_xticks([]); am.set_yticks([]); am.set_aspect("auto")
for sp in am.spines.values():
    sp.set_color("#bbbbbb")

def colour(s):
    return {"shorter": BLUE, "longer": RED}.get(s["verdict"], "#444444")
for s in seg:
    q = np.array([px(*p) for p in s["path"]])
    am.plot(q[:, 0], q[:, 1], color=colour(s) if s["level"] < 2 else GREY, lw=3.2 if s["verdict"] in ("shorter", "longer") else 1.8,
            solid_capstyle="butt", ls="-" if s["level"] < 2 else (0, (2, 1.5)))
stops = {}
for s in seg:
    stops.setdefault(s["from"], px(*s["path"][0])); stops[s["to"]] = px(*s["path"][-1])
for name, (x, y) in stops.items():
    am.plot(x, y, "o", ms=4.5, mfc="white", mec=INK, mew=.9, zorder=5)
    left = x > cx
    am.annotate(name, (x, y), xytext=(-5 if left else 5, 0), textcoords="offset points", ha="right" if left else "left",
                va="center", fontsize=7.5, bbox=dict(fc="white", ec="none", alpha=.85, pad=.8), zorder=6)
am.text(.99, .005, "© OpenStreetMap contributors", transform=am.transAxes, ha="right", va="bottom", fontsize=5, color="#555")
am.set_title("(a) Change per segment", fontsize=8.5, pad=3)

# profile: speed along the route, with 95 % intervals (Student quantile on days - 1); stop zones hatched out
from microsegments.readable import t_crit
def tq(side):
    return t_crit(json.load(open("fig1_data.json"))["dirs"][0]["days"][0 if side == "a" else 1] - 1.0)
def speed(s, side):
    v = s[side]
    t, e = v["time"], tq(side) * v["se_time"]
    return 3.6 * s["len"] / t, 3.6 * s["len"] / (t + e), 3.6 * s["len"] / max(t - e, t * .5)
zones = []
for s in seg:
    a, b = s["x0"] - x0, s["x0"] - x0 + s["len"]
    if s["stop_zone"]:
        zones.append((a, b)); continue
    if s["level"] == 2 or not s["b"]:
        continue
    for side, c, ls in (("a", "#6e6e6e", "-"), ("b", BLUE, "-")):
        v, lo, hi = speed(s, side)
        ax.fill_between([a, b], lo, hi, color=c, alpha=.18, lw=0)
        ax.plot([a, b], [v, v], color=c, lw=1.5, ls=ls, solid_capstyle="butt")
for a, b in zones:
    ax.axvspan(a, b, color="#ececec", lw=0, zorder=0)
ax.set_xlim(0, max(s["x0"] + s["len"] for s in seg) - x0)
ax.set_ylim(0, 50); ax.set_ylabel("Speed between stops (km/h)")
ax.spines[["top", "right"]].set_visible(False); ax.tick_params(width=.6, length=2.5)
ax.set_xlabel("Distance towards Roi Baudouin (m)", labelpad=1)
for k, (f, t) in enumerate(LINKS):
    r = [s for s in seg if (s["from"], s["to"]) == (f, t)]
    a, b = min(s["x0"] for s in r) - x0, max(s["x0"] + s["len"] for s in r) - x0
    ax.text((a + b) / 2, 49, f"{f} → {t}", ha="center", va="top", fontsize=7.5, fontweight="bold" if k == 1 else "normal")
    if k:
        ax.axvline(a, color="#999", lw=.6, ls=":")
ax.plot([], [], color="#6e6e6e", lw=1.5, label="Sep–Oct 2024")
ax.plot([], [], color=BLUE, lw=1.5, label="Sep–Oct 2025")
ax.fill_between([], [], [], color="#ececec", label="stop area")
ax.legend(loc="lower center", bbox_to_anchor=(.5, 1.0), ncol=3, frameon=False, fontsize=7.5, handlelength=1.6)
ax.text(-.085, 1.1, "(b)", transform=ax.transAxes, fontsize=8.5)
fig.savefig("fig1.pdf", dpi=400)
fig.savefig("/home/gaspard/.cache/ms_check.png", dpi=220)
