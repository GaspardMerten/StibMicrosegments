"""Figures 1 (what a stop-to-stop average hides) and 2 (where the time goes): tram 9 towards Roi Baudouin,
Sep-Oct 2024, evening peak. Data: fig_line9.json (stibms.demo at 10 %), fig_signals.json (OpenStreetMap)."""
import json, math
import numpy as np, matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

plt.rcParams.update({"font.family": "serif", "font.serif": ["Nimbus Roman", "Liberation Serif"], "font.size": 8,
                     "mathtext.fontset": "stix", "pdf.fonttype": 42, "axes.linewidth": .6, "hatch.linewidth": .4})
STOP, SLOW, REG, MOVE = "#b9a7d6", "#c62828", "#e0a100", "#5f6b7a"
d = next(x for x in json.load(open("fig_line9.json"))["dirs"] if x["terminus"] == "Roi Baudouin")
S = [s for s in d["segments"] if not s["term"]]
from microsegments.readable import t_crit
TQ = t_crit(d["days"][0] - 1.0)   # 95 % intervals, Student quantile on days - 1
sig = np.array([[e["lon"], e["lat"]] for e in json.load(open("fig_signals.json"))["elements"]])

def xy(p):
    p = np.atleast_2d(p)
    return np.c_[p[:, 0] * 111320 * math.cos(math.radians(50.85)), p[:, 1] * 110540]
G = xy(sig)

def signals_on(rows, x0):
    """positions (m from x0) of the signals within 20 m of the route"""
    pts = []
    for r in rows:
        q = xy(r["path"]); c = np.r_[0, np.cumsum(np.hypot(*np.diff(q, axis=0).T))]
        t = np.linspace(0, c[-1], max(2, int(c[-1] // 2)))
        pts.append(np.c_[np.interp(t, c, q[:, 0]), np.interp(t, c, q[:, 1]), r["x0"] - x0 + t * r["len"] / max(c[-1], 1e-9)])
    P = np.vstack(pts); out = []
    for g in G:
        h = np.hypot(P[:, 0] - g[0], P[:, 1] - g[1])
        if h.min() <= 20:
            out.append(P[h.argmin(), 2])
    out = np.sort(out)
    return out[np.r_[True, np.diff(out) > 15]] if len(out) else out

def links(rows):
    out = {}
    for r in rows:
        out.setdefault((r["from"], r["to"]), []).append(r)
    return list(out.items())

def short(n):
    return n.replace("Uz-Pediatrie", "UZ-Pediatrie").replace("Uz Brussel", "UZ Brussel")

# ---------------------------------------------------------------- figure 1: the hook
L = links(S)
k = next(i for i, (key, _) in enumerate(L) if key == ("Uz-Pediatrie", "Arbre Ballon"))
sel = L[k:k + 3]
rows = [r for _, v in sel for r in v]
x0 = rows[0]["x0"]; end = rows[-1]["x0"] + rows[-1]["len"] - x0
sp = signals_on(rows, x0)
fig, axs = plt.subplots(2, 1, figsize=(3.45, 2.85), sharex=True, sharey=True)
fig.subplots_adjust(left=.08, right=.995, top=.925, bottom=.235, hspace=.3)
for (key, v), n in zip(sel, range(9)):
    a, b = v[0]["x0"] - x0, v[-1]["x0"] + v[-1]["len"] - x0
    kmh = 3.6 * sum(r["len"] for r in v) / sum(r["a"]["time"] for r in v)
    axs[0].plot([a, b], [kmh, kmh], color="#222", lw=2.2, solid_capstyle="butt")
    axs[0].text((a + b) / 2, kmh + 2.5, f"{kmh:.0f} km/h", ha="center", va="bottom", fontsize=7.5)
    for ax in axs:
        if n:
            ax.axvline(a, color="#999", lw=.6, ls=":")
    axs[1].text((a + b) / 2, -.07, f"{short(key[0])} →\n{short(key[1])}", transform=axs[1].get_xaxis_transform(),
                ha="center", va="top", fontsize=6.5, linespacing=.95)
for r in rows:
    a, b = r["x0"] - x0, r["x0"] - x0 + r["len"]
    t, e = r["a"]["time"], TQ * r["a"]["se_time"]
    c = STOP if r["stop_zone"] else SLOW if r["slow"] else MOVE
    if r["stop_zone"]:
        axs[1].axvspan(a, b, color=STOP, alpha=.35, lw=0, zorder=0)
    elif r["level"] < 2:
        axs[1].fill_between([a, b], 3.6 * r["len"] / (t + e), min(45, 3.6 * r["len"] / max(t - e, t / 3)), color=c, alpha=.22, lw=0)
        axs[1].plot([a, b], [3.6 * r["len"] / t] * 2, color=c, lw=2.2 if r["slow"] else 1.5, solid_capstyle="butt")
    if r["slow"]:
        axs[1].annotate(f"{3.6 * r['len'] / t:.1f} km/h", ((a + b) / 2, 3.6 * r["len"] / t), xytext=(15, 9), textcoords="offset points",
                        color=SLOW, fontsize=7.5, fontweight="bold", va="center", arrowprops=dict(arrowstyle="-", color=SLOW, lw=.6, shrinkA=0, shrinkB=2))
for ax in axs:
    ax.set_xlim(0, end); ax.set_ylim(0, 45); ax.set_yticks([0, 15, 30, 45]); ax.spines[["top", "right"]].set_visible(False)
    ax.tick_params(width=.6, length=2.5)
axs[1].plot(sp, np.full(len(sp), 1.6), "^", color="#111", ms=4, mew=0, clip_on=False, zorder=5)
axs[1].tick_params(axis="x", labelbottom=False, length=0)
axs[0].set_title("(a) One average from stop to stop (km/h)", fontsize=8, loc="left", pad=2)
axs[1].set_title("(b) Segments sized by the data (km/h)", fontsize=8, loc="left", pad=2)
axs[1].plot([], [], "^", color="#111", ms=4, mew=0, label="traffic light"); axs[1].fill_between([], [], [], color=STOP, alpha=.35, label="stop area")
axs[1].plot([], [], color=SLOW, lw=2, label="slow spot")
fig.legend(*axs[1].get_legend_handles_labels(), loc="lower center", ncol=3, frameon=False, fontsize=7, handlelength=1.3, bbox_to_anchor=(.53, -.012))
fig.savefig("fig_hook.pdf"); fig.savefig("/home/gaspard/.cache/ms_hook.png", dpi=220)
print("hook signals", np.round(sp))

# ---------------------------------------------------------------- figure 2: the anatomy of the direction
x0 = S[0]["x0"]; end = S[-1]["x0"] + S[-1]["len"] - x0
sp = signals_on(S, x0)
fig = plt.figure(figsize=(7.16, 2.55))
ax = fig.add_axes([.056, .27, .938, .62])
TOP = 40
for r in S:
    if r["a"]["time"] is None:
        continue
    a = r["x0"] - x0; h = r["a"]["time"] * 30 / r["len"]
    c = STOP if r["stop_zone"] else REG if r["reg"] else SLOW if r["slow"] else MOVE
    unread = r["level"] == 2 and not r["stop_zone"]
    ax.bar(a, min(h, TOP), r["len"], align="edge", color="white" if unread else c, edgecolor="#999" if unread else c, lw=.3, hatch="////" if unread else None)
    if h > TOP:
        ax.text(a + r["len"] / 2, TOP + .5, f"{h:.0f}", ha="center", va="bottom", fontsize=6.5, color=c)
ax.axhline(d["typical"], color="#111", lw=.7, ls="--"); ax.axhline(2 * d["typical"], color="#111", lw=.7, ls=":")
ax.set_xlim(0, end); ax.set_ylim(0, TOP); ax.set_ylabel("Seconds per 30 m")
ax.spines[["top", "right"]].set_visible(False); ax.tick_params(width=.6, length=2.5, labelbottom=False, axis="x"); ax.set_xticks([])
tr = ax.get_xaxis_transform()
ax.plot(sp, np.full(len(sp), -.045), "^", color="#111", ms=3.4, mew=0, transform=tr, clip_on=False)
last = -1e9
for key, v in links(S):
    a = v[0]["x0"] - x0
    ax.plot([a, a], [-.1, 0], color="#555", lw=.6, transform=tr, clip_on=False)
    if a - last > end / 34:
        ax.text(a, -.12, short(key[0]), rotation=38, rotation_mode="anchor", ha="right", va="top", fontsize=6.5, transform=tr)
        last = a
sh = d["split"]; T = sum(sh.values())
from matplotlib.patches import Patch
from matplotlib.lines import Line2D
H = [Patch(color=c, label=f"{n} {100 * sh[k] / T:.0f} %") for k, n, c in
     (("stop", "stop areas", STOP), ("slow", "slow spots", SLOW), ("regulation", "scheduled waiting", REG), ("moving", "other time", MOVE)) if sh[k] > 0]
H += [Line2D([], [], color="#111", ls="--", lw=.7, label="typical pace"), Line2D([], [], color="#111", ls=":", lw=.7, label="twice typical"),
      Line2D([], [], color="#111", marker="^", ls="", ms=3.4, label="traffic light")]
fig.legend(handles=H, loc="upper center", ncol=len(H), frameon=False, fontsize=7, handlelength=1.1, columnspacing=.8, handletextpad=.4)
fig.savefig("fig_anatomy.pdf"); fig.savefig("/home/gaspard/.cache/ms_anat.png", dpi=220)
print("split", sh, round(T), "typical", d["typical"], "days", d["days"])
slow = [r for r in S if r["slow"]]
print(len(slow), [(r["from"], r["to"], round(r["len"]), r["a"]["time"]) for r in sorted(slow, key=lambda r: -r["a"]["time"] / r["len"])][:6])
