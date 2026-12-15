"""`rbench report RESULTS_DIR --html`: one self-contained report.html from
summary.json alone (inline CSS and JS, no network), for a run read without
the website.

One section per area; filters and grouping by category, workload and
deployment (`system.toml`, recorded in `provenance`); embedded systems in their
own table, never ranked against client-server systems (CHARTER §2); the scale
and host statement above every table (CHARTER §2); a failed outcome check shown
as wrong (CHARTER §6); smoke runs refused (CHARTER §2).
"""

from __future__ import annotations

import html
import json
import os
import re
from typing import Any

from . import viz
from .systems import AREAS, CATEGORIES, WORKLOADS
from .viz_assets import VIZ_CSS, VIZ_JS

# Quality first (CHARTER §6), then throughput, then latency; every other
# metric follows in name order.
_FIRST = ["recall_at_10", "ndcg_at_10", "mrr_at_10", "fact_f1", "qps", "rows_per_s", "docs_per_s", "commits_per_s",
          "valid_rows_per_s", "p50_ms", "p95_ms", "p99_ms", "mean_ms", "max_ms", "load_s", "time_until_queryable_s"]

_AREA_TITLES = {"vector": "Vector search", "filtering": "Filtered vector search", "text": "Text search", "hybrid": "Hybrid search",
                "schema": "Schema", "write": "Writes", "aggregations": "Aggregations", "traversals": "Traversals"}


class Refused(ValueError):
    """The summary may not be rendered (a smoke run, or mixed scales)."""


def refusal(summary: dict[str, Any]) -> str | None:
    systems = (summary.get("provenance") or {}).get("systems") or {}
    if not systems:
        return "no provenance in summary.json (re-run `rbench report` on a run with env-<system>.json files)"
    scales = {s.get("scale") for s in systems.values()}
    if scales - {"dev", "full"}:
        return "smoke runs are never reported (CHARTER §2)"
    if len(scales) > 1:
        return "systems ran at different scales, which are never shown together (CHARTER §2)"
    return None


def _esc(v: Any) -> str:
    return html.escape(str(v), quote=True)


def _num(v: float) -> str:
    if isinstance(v, int) or float(v).is_integer():
        return f"{int(v):,}"
    a = abs(v)
    if a >= 100:
        return f"{v:,.0f}"
    if a >= 1:
        return f"{v:.2f}"
    return f"{v:.3g}"


def _metric_order(names: set[str]) -> list[str]:
    return [m for m in _FIRST if m in names] + sorted(names - set(_FIRST))


def _status(cell: dict[str, Any]) -> tuple[str, str, str]:
    """(css class, text, tooltip) of a series' status cell."""
    if cell.get("wrong"):
        return "wrong", "wrong", "an outcome check failed: its numbers are not comparable (CHARTER §6)"
    if cell.get("support") == "timed out":
        return "error", "timed out", cell.get("reason") or "past the area limit"
    if cell.get("errors"):
        return "error", f"error ({len(cell['errors'])})", "; ".join(str(e) for e in cell["errors"])
    support = cell.get("support")
    if support == "out of scope":
        return "scope", "", cell.get("reason") or "out of scope (CHARTER §11)"
    if support == "not supported":
        return "unsupported", "not supported", cell.get("reason") or ""
    if support and support.startswith("not run"):
        return "unsupported", support, cell.get("reason") or "stopped at the system's wall-clock cap (METHOD §8a)"
    return "ok", support or "", ""


def _rows(summary: dict[str, Any], area: str, names: list[str]) -> tuple[list[tuple[str, str, dict[str, Any]]], list[str]]:
    rows, metrics = [], set()
    for name in names:
        for series, cell in ((summary["results"].get(name) or {}).get(area) or {}).items():
            # The area-level row only matters when it says something.
            if series == "*" and not (cell.get("errors") or cell.get("support") in ("not supported", "out of scope", "timed out") or str(cell.get("support")).startswith("not run")):
                continue
            rows.append((name, series, cell))
            metrics |= set(cell.get("metrics") or {})
    return rows, _metric_order(metrics)


def _vals(p: dict[str, Any], key: str) -> list[str]:
    """A system's filter values; a run recorded without a classification is
    "unclassified", so the filters never hide it."""
    if key == "deployment":
        return [p.get("deployment") or "server"]
    return list(p.get(key) or []) or ["unclassified"]


def _primary(p: dict[str, Any]) -> str:
    return p.get("primary_category") or _vals(p, "categories")[0]


def _data_attrs(name: str, p: dict[str, Any]) -> str:
    return (f'data-system="{_esc(name)}" data-deployment="{_esc(_vals(p, "deployment")[0])}" '
            f'data-categories="{_esc(" ".join(_vals(p, "categories")))}" data-primary="{_esc(_primary(p))}" '
            f'data-workload="{_esc(" ".join(_vals(p, "workload")))}"')


def _tag(p: dict[str, Any]) -> str:
    """A small category tag next to a system's name: its primary category,
    and how many more it has (all of them on hover)."""
    cats = _vals(p, "categories")
    more = f" +{len(cats) - 1}" if len(cats) > 1 else ""
    return f' <span class="tag" title="{_esc(", ".join(cats))}">{_esc(_primary(p))}{more}</span>'


def host_short(host: str) -> str:
    """'dev scale · workstation-12g · 8 threads, 12 GB per DB' from the full
    statement (results.host_statement)."""
    scale = host.split(" scale", 1)[0]
    profile = re.search(r"host profile (\S+?):", host)
    each = re.search(r"each database (\S+) threads .*? and (\d+(?:\.\d+)?)([kmgt])?b?;", host, re.I)
    parts = [f"{scale} scale"] + ([profile.group(1)] if profile else [])
    if each:
        parts.append(f"{each.group(1)} threads, {each.group(2)} {(each.group(3) or '').upper()}B per DB")
    return " · ".join(parts)


def _hosts(prov: dict[str, Any], names: list[str]) -> list[str]:
    if prov.get("host"):
        return [prov["host"]]
    return sorted({prov["systems"][n]["host"] for n in names if n in prov["systems"]})


def _host_full(prov: dict[str, Any], names: list[str]) -> str:
    return "".join(f'<p class="host"><b>Scale and host:</b> {_esc(h)}</p>' for h in _hosts(prov, names))


def _host_pill(prov: dict[str, Any], names: list[str]) -> str:
    """The scale and host above a table or chart: one line that opens to the full statement (CHARTER §2)."""
    return "".join(f'<details class="hostpill"><summary>{_esc(host_short(h))}</summary><p class="host"><b>Scale and host:</b> {_esc(h)}</p></details>'
                   for h in _hosts(prov, names))


def _table(summary: dict[str, Any], area: str, names: list[str], caption: str) -> str:
    prov = summary["provenance"]
    rows, metrics = _rows(summary, area, names)
    if not rows:
        return ""
    head = "".join(f"<th>{_esc(m)}</th>" for m in metrics)
    body = []
    for name, series, cell in rows:
        p = prov["systems"].get(name) or {}
        cls, text, tip = _status(cell)
        vals = []
        for m in metrics:
            v = (cell.get("metrics") or {}).get(m)
            if v is None or cls in ("wrong", "unsupported", "scope"):
                vals.append('<td class="num"></td>')
            else:
                vals.append(f'<td class="num" title="min {_esc(_num(v["min"]))}, max {_esc(_num(v["max"]))}">{_num(v["median"])}</td>')
        body.append(
            f'<tr class="{cls}" {_data_attrs(name, p)}>'
            f'<td class="sys">{_esc(p.get("label") or name)}{_tag(p)}</td><td>{_esc("(area)" if series == "*" else series)}</td>'
            f'<td class="status" title="{_esc(tip)}">{_esc(text)}</td><td class="num">{cell.get("reps") or ""}</td>{"".join(vals)}</tr>')
    return (f'<div class="tablewrap">{_host_pill(prov, names)}<table data-area="{_esc(area)}"><caption>{_esc(caption)}</caption>'
            f'<thead><tr><th>System</th><th>Series</th><th>Status</th><th>Reps</th>{head}</tr></thead>'
            f'<tbody>{"".join(body)}</tbody></table></div>')


def render(summary: dict[str, Any]) -> str:
    reason = refusal(summary)
    if reason:
        raise Refused(reason)
    prov = summary["provenance"]
    systems = prov["systems"]
    present = sorted(n for n in summary.get("results") or {} if n in systems)
    servers = [n for n in present if systems[n].get("deployment") != "embedded"]
    embedded = [n for n in present if systems[n].get("deployment") == "embedded"]
    scale = next(iter(systems.values())).get("scale")

    banner = ""
    if not prov.get("publishable"):
        items = "".join(f"<li>{_esc(r)}</li>" for r in prov.get("not_publishable_because") or [])
        banner = f'<div class="banner"><b>Not publishable.</b> This run is for internal reading only:<ul>{items}</ul></div>'

    sections = []
    for area in AREAS:
        parts = []
        t = _table(summary, area, servers, "Client-server systems")
        if t:
            parts.append(t)
        t = _table(summary, area, embedded, "Embedded class (in-process, no network hop): never ranked against client-server systems (CHARTER §2)")
        if t:
            parts.append(t)
        if not parts:
            continue
        notice = (summary.get("notices") or {}).get(area)
        notice_html = f'<p class="notice">{_esc(notice)}</p>' if notice else ""
        sections.append(f'<section id="{area}"><h2>{_esc(_AREA_TITLES.get(area, area))}</h2>{notice_html}'
                        f'<div class="viz" data-area="{area}"></div>{"".join(parts)}</section>')

    sys_rows = "".join(
        f'<tr {_data_attrs(n, systems[n])}>'
        f'<td class="sys">{_esc(systems[n].get("label") or n)}</td><td>{_esc(", ".join(systems[n].get("categories") or []))} (primary: {_esc(_primary(systems[n]))})</td>'
        f'<td>{_esc(", ".join(systems[n].get("workload") or []))}</td><td>{_esc(systems[n].get("deployment") or "server")}</td>'
        f'<td>{_esc(", ".join(systems[n].get("images") or {}) or (systems[n].get("package") or {}).get("pinned") or "")}</td>'
        f'<td>{_esc(systems[n].get("vendor_reviewed") or "")}</td></tr>'
        for n in present)
    systems_table = (f'<section id="systems"><h2>Systems</h2><div class="tablewrap">{_host_pill(prov, present)}<table data-area="systems">'
                     f'<thead><tr><th>System</th><th>Categories</th><th>Workload</th><th>Deployment</th><th>Pinned</th><th>Vendor reviewed</th></tr></thead>'
                     f'<tbody>{sys_rows}</tbody></table></div></section>')

    def boxes(key: str, values: list[str]) -> str:
        used = {v for n in present for v in _vals(systems[n], key)}
        return "".join(f'<label><input type="checkbox" data-filter="{key}" value="{_esc(v)}" checked> {_esc(v)}</label>'
                       for v in values + ["unclassified"] if v in used)

    nav = "".join(f'<a href="#{a}">{_esc(_AREA_TITLES.get(a, a))}</a>' for a in AREAS if f'id="{a}"' in "".join(sections))
    return _PAGE.format(
        title=_esc(f"rbench report: {summary.get('run', '')}"),
        run=_esc(summary.get("run", "")),
        scale=_esc(scale),
        banner=banner,
        nav=nav,
        host_full=_host_full(prov, present),
        # the charts copy this pill above each of them
        overview_host=f'<div id="hostpill" hidden>{_host_pill(prov, present)}</div>',
        cats=boxes("categories", CATEGORIES),
        workloads=boxes("workload", WORKLOADS),
        deployments=boxes("deployment", ["server", "embedded"]),
        systems=systems_table,
        sections="".join(sections),
        css=_CSS + VIZ_CSS,
        js=_JS + VIZ_JS,
        data=_json_script(viz.payload(summary)),
    )


def _json_script(data: Any) -> str:
    """JSON inside <script type="application/json">: '</' cannot end the element."""
    return json.dumps(data, separators=(",", ":"), ensure_ascii=False).replace("</", "<\\/")


def write_html(results_dir: str) -> str:
    """Write RESULTS_DIR/report.html from RESULTS_DIR/summary.json."""
    with open(os.path.join(results_dir, "summary.json"), encoding="utf-8") as fh:
        summary = json.load(fh)
    page = render(summary)
    path = os.path.join(results_dir, "report.html")
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(page)
    return path


_CSS = """
:root{--bg:#fbfbfa;--fg:#1d1d1f;--muted:#5f6368;--line:#dcdcd8;--head:#f0f0ec;--accent:#2f5fb3;--warn-bg:#fff4e0;--warn-fg:#7a4b00;
--wrong:#b3261e;--wrong-bg:#fdecea;--err:#8a5a00;--unsup:#6b6b6b;--group:#e8edf6}
@media (prefers-color-scheme: dark){:root:not([data-theme="light"]){--bg:#151618;--fg:#e6e6e3;--muted:#a0a3a8;--line:#33353a;--head:#1f2024;
--accent:#8ab4f8;--warn-bg:#3a2c12;--warn-fg:#ffd08a;--wrong:#f2b8b5;--wrong-bg:#3c1f1d;--err:#e8c070;--unsup:#9a9a9a;--group:#232b3a}}
:root[data-theme="dark"]{--bg:#151618;--fg:#e6e6e3;--muted:#a0a3a8;--line:#33353a;--head:#1f2024;--accent:#8ab4f8;--warn-bg:#3a2c12;
--warn-fg:#ffd08a;--wrong:#f2b8b5;--wrong-bg:#3c1f1d;--err:#e8c070;--unsup:#9a9a9a;--group:#232b3a}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--fg);font:14px/1.45 system-ui,-apple-system,"Segoe UI",sans-serif}
header,main{max-width:1400px;margin:0 auto;padding:0 16px}
header{padding-top:20px}
h1{font-size:20px;margin:0 0 4px}h2{font-size:17px;margin:28px 0 8px}
.meta{color:var(--muted);margin:0 0 12px}
nav{display:flex;flex-wrap:wrap;gap:2px 12px}nav a{color:var(--accent);text-decoration:none}
.banner{background:var(--warn-bg);color:var(--warn-fg);border-radius:6px;padding:10px 14px;margin:12px 0}
.banner ul{margin:4px 0 0 18px;padding:0}
.controls{position:sticky;top:0;z-index:2;background:var(--bg);border-bottom:1px solid var(--line);padding:8px 0;display:flex;flex-wrap:wrap;gap:6px 18px;align-items:center}
.controls fieldset{border:0;padding:0;margin:0;display:flex;flex-wrap:wrap;gap:4px 10px;align-items:center}
.controls legend{float:left;font-weight:600;margin-right:6px}
.controls input[type=search]{background:var(--bg);color:var(--fg);border:1px solid var(--line);border-radius:4px;padding:3px 6px;min-width:12em}
.controls select,.controls button{background:var(--head);color:var(--fg);border:1px solid var(--line);border-radius:4px;padding:3px 8px}
.host{color:var(--muted);font-size:12.5px;margin:6px 0}
details.hostpill{margin:4px 0 6px;font-size:12px;color:var(--muted)}
details.hostpill summary{display:inline-block;cursor:pointer;list-style:none;border:1px solid var(--line);border-radius:999px;padding:1px 10px;background:var(--head)}
details.hostpill summary::-webkit-details-marker{display:none}
details.hostpill[open] summary{margin-bottom:2px}
.tag{display:inline-block;font-weight:400;font-size:10.5px;color:var(--muted);border:1px solid var(--line);border-radius:4px;padding:0 4px;margin-left:4px;vertical-align:1px}
.notice{font-size:12.5px;font-style:italic;color:var(--muted)}
.tablewrap{overflow-x:auto;margin-bottom:14px}
table{border-collapse:collapse;font-size:12.5px;min-width:100%}
caption{text-align:left;font-weight:600;padding:4px 0}
th,td{border-bottom:1px solid var(--line);padding:3px 8px;text-align:left;white-space:nowrap;vertical-align:top}
th{background:var(--head);position:sticky;top:0}
td.num{text-align:right;font-variant-numeric:tabular-nums}
td.sys{font-weight:600}
tr.wrong td{background:var(--wrong-bg)}tr.wrong td.status{color:var(--wrong);font-weight:700}
tr.error td.status{color:var(--err);font-weight:600}
tr.unsupported td,tr.scope td{color:var(--unsup)}
tr.group td{background:var(--group);font-weight:700}
tr[hidden]{display:none}
footer{max-width:1400px;margin:24px auto;padding:0 16px;color:var(--muted);font-size:12px}
"""

_JS = """
(function(){
  var root=document.documentElement;
  try{var t=localStorage.getItem('rbench-theme');if(t)root.setAttribute('data-theme',t);}catch(e){}
  document.getElementById('theme').addEventListener('click',function(){
    var dark=root.getAttribute('data-theme')==='dark'||(!root.getAttribute('data-theme')&&matchMedia('(prefers-color-scheme: dark)').matches);
    var next=dark?'light':'dark';root.setAttribute('data-theme',next);
    try{localStorage.setItem('rbench-theme',next);}catch(e){}
  });
  var tables=[].slice.call(document.querySelectorAll('table[data-area]'));
  var originals=tables.map(function(t){return [].slice.call(t.tBodies[0].rows);});
  function checked(key){return [].slice.call(document.querySelectorAll('input[data-filter="'+key+'"]:checked')).map(function(i){return i.value;});}
  function vals(row,key){var v=row.getAttribute('data-'+key)||'';return v?v.split(' '):[];}
  function anyIn(a,b){for(var i=0;i<a.length;i++)if(b.indexOf(a[i])>=0)return true;return false;}
  function apply(){
    var cats=checked('categories'),wls=checked('workload'),deps=checked('deployment');
    var q=document.getElementById('q').value.toLowerCase(),by=document.getElementById('group').value;
    if(by==='categories')by='primary';  // one place per system
    tables.forEach(function(t,ti){
      var keep=originals[ti].filter(function(r){
        var text=r.cells[0].textContent.toLowerCase()+' '+(r.cells[1]?r.cells[1].textContent.toLowerCase():'');
        return anyIn(vals(r,'categories'),cats)&&anyIn(vals(r,'workload'),wls)&&deps.indexOf(r.getAttribute('data-deployment'))>=0&&(!q||text.indexOf(q)>=0);
      });
      var body=document.createElement('tbody'),cols=t.tHead.rows[0].cells.length;
      if(by==='none'){keep.forEach(function(r){body.appendChild(r);});}
      else{
        var groups=[];keep.forEach(function(r){vals(r,by).forEach(function(g){if(groups.indexOf(g)<0)groups.push(g);});});
        groups.sort().forEach(function(g){
          var h=document.createElement('tr');h.className='group';var c=document.createElement('td');c.colSpan=cols;c.textContent=g;h.appendChild(c);body.appendChild(h);
          keep.forEach(function(r){if(vals(r,by).indexOf(g)>=0)body.appendChild(r.cloneNode(true));});
        });
      }
      t.replaceChild(body,t.tBodies[0]);
      t.parentNode.hidden=!keep.length;
    });
  }
  [].slice.call(document.querySelectorAll('.controls input,.controls select')).forEach(function(el){el.addEventListener('input',apply);el.addEventListener('change',apply);});
  apply();
})();
"""

_PAGE = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{title}</title>
<style>{css}</style>
</head>
<body>
<header>
<h1>rbench results: {run}</h1>
<p class="meta">{scale} scale. Each cell is the median of the repetitions; hover a number for min and max. Embedded systems are a separate class and are never ranked against client-server systems.</p>
{host_full}
{banner}
<nav>{nav}<a href="#systems">Systems</a></nav>
</header>
<main>
<div class="controls">
<fieldset><legend>Category</legend>{cats}</fieldset>
<fieldset><legend>Workload</legend>{workloads}</fieldset>
<fieldset><legend>Deployment</legend>{deployments}</fieldset>
<label>Group by <select id="group"><option value="none" selected>nothing</option><option value="categories">primary category</option><option value="workload">workload</option><option value="deployment">deployment</option></select></label>
<input id="q" type="search" placeholder="system or series">
<button id="theme" type="button">Light / dark</button>
</div>
<section id="overview"><h2>Overview</h2>{overview_host}<div id="viz-overview"></div></section>
{sections}
{systems}
</main>
<footer>Written by <code>rbench report --html</code> from summary.json. Categories and workload come from each vendor's own description (systems/&lt;name&gt;/system.toml).</footer>
<div id="tip" role="tooltip"></div>
<script type="application/json" id="viz-data">{data}</script>
<script>{js}</script>
</body>
</html>
"""
