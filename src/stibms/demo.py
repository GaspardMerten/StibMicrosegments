"""The demo page's data: segments as short as an error target allows (chosen on period A), their time per vehicle at the
peak, and the same segments over period B with a before / after verdict (``microsegments.readable``)."""
from __future__ import annotations

import numpy as np
import polars as pl

from . import analysis as A


def prepare(data, cq) -> dict:
    """Everything that does not depend on the target: one load, both periods' daily counts per direction."""
    from microsegments import readable as R
    da, db = A._compare_dates(data, cq)
    ld = A.load(data, cq.line, sorted(set(da) | set(db)), "ces périodes")
    A._check_seen(data, cq, ld, da, db)
    segs = A._segments(ld, cq)
    cube = A._count(ld, segs, cq)
    an = [A._analyse(data, cube, ld, segs, cq, d)[0] for d in (da, db)]
    if not an[0].days or not an[1].days:
        raise A.NotFound("période sans jour utilisable")
    links = {k: (f, t) for k, f, t in ld.net.links.select("link_key", "from_name", "to_name").unique("link_key").iter_rows()}
    regulated = _regulation_links(data, cq.line, da) | _terminus_links(ld.net)
    dirs = []
    for d, dd in an[0].dirs.items():
        if d not in an[1].dirs:
            continue
        uid = dd.display_uid
        ks, na, pa = R.direction_days(an[0], d, reference=cq.ref)
        kb, nb, pb = R.direction_days(an[1], d, reference=cq.ref)
        # the same physical segments in period B, matched by key (its own display pattern may differ)
        other = an[1].dirs[d]
        pos = {k: i for i, k in enumerate(other.seg_keys[kb])}
        take = np.array([pos.get(k, -1) for k in dd.seg_keys[ks]])
        nb, pb = (np.where(take >= 0, x[:, :, np.maximum(take, 0)], 0.0) for x in (nb, pb))
        geo = {(r[0], r[1]): r[2] for r in segs.filter(pl.col("pattern_uid") == uid)
               .select("seg_key", "seg_idx", "geometry").iter_rows()}
        path = [geo[(k, i)] for k, i in zip(dd.seg_keys[ks], dd.pattern_seg_idx[uid])]
        link = dd.seg_link[ks]
        dirs.append({"direction": int(d), "a": (na, pa), "b": (nb, pb), "path": path, "len": dd.seg_len[ks],
                     "x0": dd.pattern_x0[uid], "group": R.groups(link, dd.seg_zone[ks]), "zone": dd.seg_zone[ks],
                     "names": [links.get(dd.link_keys[i], ("", "")) for i in link],
                     # the first and last link carry the wait at the terminus; regulation links, planned waiting
                     "term": (link == link[0]) | (link == link[-1]),
                     "reg": np.array([dd.link_keys[i] in regulated for i in link])})
    if not dirs:
        raise A.NotFound("aucune direction commune aux deux périodes")
    return {"tau": an[0].params.tick_s, "dirs": dirs}


def _regulation_links(data, line: str, dates) -> set[str]:
    """Links the platform's monthly regulation test flags (``stibms.linkcube``) in any month of ``dates``."""
    from . import linkcube
    out: set[str] = set()
    for month in sorted({d.strftime("%Y-%m") for d in dates}):
        rel = linkcube.rel(month, "links")
        if data.store.exists(rel):
            t = data.store.read_parquet(rel).filter((pl.col("line") == line) & pl.col("reg_r").fill_null(False))
            out |= set(t["link_key"].to_list())
    return out


TERMINUS_SHARE = 0.05    # share of the trips starting or ending at a stop that makes it a regular terminus


def _terminus_links(net) -> set[str]:
    """Links next to a stop where trips regularly start or end, short workings included: vehicles may wait there."""
    trips = net.pattern_days.group_by("pattern_uid").agg(pl.col("n_trips").sum())
    p = net.patterns.select("pattern_uid", "stop_names").unique("pattern_uid").join(trips, on="pattern_uid")
    ends = (pl.concat([p.select(pl.col("stop_names").list.first().alias("name"), "n_trips"),
                       p.select(pl.col("stop_names").list.last().alias("name"), "n_trips")])
            .group_by("name").agg(pl.col("n_trips").sum()).filter(pl.col("n_trips") >= TERMINUS_SHARE * p["n_trips"].sum()))
    names = ends["name"].implode()
    return set(net.links.filter(pl.col("from_name").is_in(names) | pl.col("to_name").is_in(names))["link_key"])


Z95 = 2.0  # the threshold bounds the error at 95 % confidence: two standard errors


def result(prep: dict, cq, target: float) -> dict:
    from microsegments import readable as R
    tau, out = prep["tau"], []
    for p in prep["dirs"]:
        m, va = R.readable(*p["a"], p["len"], p["group"], tau, target / Z95)
        vb = R.values(*p["b"], m.lab, p["len"], tau)
        # before / after flags of the direction, false discovery rate held at R.FDR (Welch t, Benjamini-Hochberg)
        flags = R.verdicts(va["time"], va["se_time"], vb["time"], vb["se_time"], va["days"], vb["days"])
        rows = []
        for i, (s, e) in enumerate(zip(m.start, m.stop)):
            def side(v):
                return {k: _num(v[k][i]) for k in ("time", "se_time", "lost", "se_lost")}
            a, b = side(va), side(vb)
            seen_b = bool(p["b"][1][0][:, s:e].sum() > 0 and p["b"][1][1][:, s:e].sum() > 0)
            verdict = None
            if m.trust[i] < 2 and seen_b and a["time"] is not None and b["time"] is not None:
                verdict = flags[i]
            rows.append({"path": [pt for j in range(s, e) for pt in p["path"][j]], "x0": _num(p["x0"][s]),
                         "len": _num(m.length[i]), "level": int(m.trust[i]), "stop_zone": str(p["zone"][s]) == "stop",
                         "term": bool(p["term"][s]), "reg": bool(p["reg"][s]),
                         "from": p["names"][s][0].title(), "to": p["names"][s][1].title(), "a": a,
                         "b": b if seen_b else None, "verdict": verdict})
        # where the time goes, on period A
        cand = (m.trust < 2) & ~np.array([r["stop_zone"] or r["term"] or r["reg"] for r in rows])
        slow, typical = R.slow_spots(va["time"], va["se_time"], m.length, cand, days=va["days"])
        for r, x in zip(rows, slow):
            r["slow"] = bool(x)
        out.append({"direction": p["direction"], "terminus": p["names"][-1][1].title(), "segments": rows,
                    "days": [va["days"], vb["days"]], "typical": _num(typical), "split": _split(rows),
                    # 95 % half-width factors of each period (Student quantile on days - 1; normal below MIN_DAYS)
                    "q": [_num(R.t_crit(n - 1.0)) if n >= R.MIN_DAYS else R.Z for n in (va["days"], vb["days"])]})
    return {"line": cq.line, "target": target, "query": cq.canonical(), "min_days": R.MIN_DAYS, "dirs": out}


def _split(rows: list[dict]) -> dict:
    """Peak seconds per vehicle of period A between the terminal links: in stop areas, at slow spots, where
    vehicles may wait by design (regulation links and links next to a regular terminus), and the rest."""
    s = {"stop": 0.0, "slow": 0.0, "regulation": 0.0, "moving": 0.0}
    for r in rows:
        if r["term"] or r["a"]["time"] is None:
            continue
        k = "stop" if r["stop_zone"] else "regulation" if r["reg"] else "slow" if r["slow"] else "moving"
        s[k] += r["a"]["time"]
    return {k: round(v, 1) for k, v in s.items()}


def _num(x):
    return None if not np.isfinite(x) else round(float(x), 3)
