"""Server-rendered HTML for the AtlasFlow control tower.

Everything is generated with the Python standard library.  There is no React,
no Node build step, no Superset page that can remain blank: if there is no data
the dashboard renders an explicit empty state with the commands to fix it.
"""
from __future__ import annotations

import html
from typing import Any

from .. import config

OP_LABELS = {"c": "INSERT", "u": "UPDATE", "d": "DELETE", "r": "SNAPSHOT"}

CSS = """
:root {
  --bg: #070d19;
  --bg-soft: #0b1424;
  --panel: #0f1b2f;
  --panel-2: #13223a;
  --line: #20324e;
  --ink: #e9f0fb;
  --muted: #8ea4c4;
  --accent: #38bdf8;
  --accent-2: #22d3ee;
  --high: #ef4444;
  --medium: #f59e0b;
  --watch: #38bdf8;
  --low: #22c55e;
  --shadow: 0 18px 40px rgba(0, 0, 0, .25);
}
* { box-sizing: border-box; }
html { scroll-behavior: smooth; }
body {
  margin: 0;
  background:
    radial-gradient(1100px 500px at 85% -10%, rgba(56, 189, 248, .13), transparent 60%),
    radial-gradient(900px 500px at 0% 0%, rgba(34, 211, 238, .08), transparent 55%),
    var(--bg);
  color: var(--ink);
  font-family: "Segoe UI", Inter, system-ui, -apple-system, BlinkMacSystemFont, Arial, sans-serif;
  font-size: 15px;
  line-height: 1.5;
  min-height: 100vh;
}
a { color: var(--accent); text-decoration: none; }
a:hover { text-decoration: underline; }
code, pre, .mono { font-family: "Cascadia Code", Consolas, "SFMono-Regular", Menlo, monospace; }
.topbar {
  position: sticky; top: 0; z-index: 20;
  display: flex; align-items: center; justify-content: space-between; gap: 18px;
  padding: 14px clamp(18px, 4vw, 54px);
  background: rgba(7, 13, 25, .86);
  border-bottom: 1px solid var(--line);
  backdrop-filter: blur(14px);
}
.brand { display: flex; align-items: center; gap: 12px; }
.brand-mark {
  display: grid; place-items: center; width: 42px; height: 42px;
  border-radius: 13px;
  background: linear-gradient(135deg, var(--accent), #2563eb);
  color: #04101f; font-weight: 900; letter-spacing: -.06em;
  box-shadow: 0 8px 20px rgba(56, 189, 248, .22);
}
.brand strong { display: block; font-size: 18px; letter-spacing: -.02em; }
.brand small { display: block; color: var(--muted); font-size: 11px; letter-spacing: .14em; text-transform: uppercase; }
.nav { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
.nav a {
  padding: 8px 12px; border-radius: 10px; color: var(--muted);
  font-size: 13px; font-weight: 600;
}
.nav a:hover { color: var(--ink); background: var(--panel); text-decoration: none; }
.nav a.active { color: var(--ink); background: var(--panel-2); box-shadow: inset 0 0 0 1px var(--line); }
.wrap { width: min(1320px, calc(100% - 36px)); margin: 0 auto; padding: 30px 0 60px; }
.hero {
  display: flex; justify-content: space-between; align-items: flex-end; gap: 24px;
  padding: 22px 0 26px;
}
.eyebrow {
  margin: 0 0 10px; color: var(--accent-2); font-size: 11px; font-weight: 800;
  letter-spacing: .22em; text-transform: uppercase;
}
h1 { margin: 0 0 8px; font-size: clamp(28px, 3.8vw, 46px); letter-spacing: -.045em; line-height: 1.05; }
h2 { margin: 0 0 4px; font-size: 16px; letter-spacing: -.01em; }
h3 { margin: 0; font-size: 14px; }
.sub { margin: 0; color: var(--muted); max-width: 760px; }
.hero-actions { display: flex; gap: 8px; flex-wrap: wrap; justify-content: flex-end; }
.btn, button {
  appearance: none; border: 1px solid transparent; border-radius: 11px;
  padding: 10px 14px; font: inherit; font-size: 13px; font-weight: 700;
  cursor: pointer; color: #04101f; background: var(--accent);
  transition: transform .15s ease, filter .15s ease, background .15s ease;
}
.btn:hover, button:hover { filter: brightness(1.08); transform: translateY(-1px); text-decoration: none; }
.btn.secondary { background: var(--panel-2); color: var(--ink); border-color: var(--line); }
.btn.danger { background: #f97316; color: #190a02; }
.btn.ghost { background: transparent; color: var(--muted); border-color: var(--line); }
.flash {
  margin: 0 0 20px; padding: 12px 15px; border-radius: 12px;
  border: 1px solid rgba(34, 211, 238, .28); background: rgba(34, 211, 238, .08);
  color: #c8f4ff; font-size: 13px;
}
.grid-kpi { display: grid; grid-template-columns: repeat(auto-fit, minmax(190px, 1fr)); gap: 14px; margin-bottom: 16px; }
.card {
  background: linear-gradient(180deg, rgba(19, 34, 58, .92), rgba(15, 27, 47, .92));
  border: 1px solid var(--line); border-radius: 16px;
  box-shadow: var(--shadow); padding: 18px;
}
.kpi { position: relative; overflow: hidden; }
.kpi::after {
  content: ""; position: absolute; inset: auto -30px -55px auto; width: 120px; height: 120px;
  border-radius: 50%; background: currentColor; opacity: .07;
}
.kpi .label { color: var(--muted); font-size: 11px; font-weight: 800; letter-spacing: .13em; text-transform: uppercase; }
.kpi .value { margin: 8px 0 2px; font-size: 36px; font-weight: 850; letter-spacing: -.05em; line-height: 1; }
.kpi .hint { color: var(--muted); font-size: 12px; }
.kpi.high { color: var(--high); }
.kpi.medium { color: var(--medium); }
.kpi.cyan { color: var(--accent); }
.kpi.green { color: var(--low); }
.grid-2 { display: grid; grid-template-columns: minmax(0, 1.1fr) minmax(0, 1.9fr); gap: 14px; margin-bottom: 14px; }
.panel-head { display: flex; align-items: flex-start; justify-content: space-between; gap: 14px; margin-bottom: 14px; }
.panel-head p { margin: 4px 0 0; color: var(--muted); font-size: 12px; }
.chip {
  display: inline-flex; align-items: center; gap: 7px; padding: 5px 9px;
  border: 1px solid var(--line); border-radius: 999px;
  background: var(--bg-soft); color: var(--muted); font-size: 11px; font-weight: 700;
  white-space: nowrap;
}
.chip .dot { width: 7px; height: 7px; border-radius: 50%; background: var(--low); box-shadow: 0 0 0 4px rgba(34, 197, 94, .12); }
.donut-wrap { display: flex; align-items: center; gap: 22px; flex-wrap: wrap; }
.donut {
  width: 170px; height: 170px; border-radius: 50%; flex: 0 0 auto;
  display: grid; place-items: center; position: relative;
  box-shadow: inset 0 0 0 1px rgba(255,255,255,.05);
}
.donut::after { content: ""; position: absolute; inset: 20px; border-radius: 50%; background: var(--panel); }
.donut-center { position: relative; z-index: 2; text-align: center; }
.donut-center strong { display: block; font-size: 32px; letter-spacing: -.05em; line-height: 1; }
.donut-center span { color: var(--muted); font-size: 10px; letter-spacing: .12em; text-transform: uppercase; }
.legend { flex: 1 1 150px; display: grid; gap: 9px; }
.legend-row { display: grid; grid-template-columns: 10px 1fr auto; gap: 10px; align-items: center; font-size: 13px; }
.legend-dot { width: 9px; height: 9px; border-radius: 50%; }
.legend-row b { font-variant-numeric: tabular-nums; }
.legend-row small { color: var(--muted); }
.health { display: grid; gap: 2px; }
.health-row { display: flex; align-items: center; justify-content: space-between; gap: 12px; padding: 11px 0; border-bottom: 1px solid rgba(32, 50, 78, .75); }
.health-row:last-child { border-bottom: 0; }
.health-row span { color: var(--muted); font-size: 12px; }
.health-row b { font-variant-numeric: tabular-nums; }
.bars { display: grid; gap: 12px; }
.bar-row { display: grid; grid-template-columns: minmax(110px, 150px) 1fr 36px; gap: 10px; align-items: center; }
.bar-label { color: var(--muted); font-size: 12px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.bar-track { height: 8px; background: #0a1526; border-radius: 999px; overflow: hidden; }
.bar-fill { height: 100%; border-radius: 999px; background: linear-gradient(90deg, #f97316, #ef4444); }
.bar-fill.cyan { background: linear-gradient(90deg, #22d3ee, #3b82f6); }
.bar-row b { font-size: 12px; text-align: right; font-variant-numeric: tabular-nums; }
.filters {
  display: flex; gap: 9px; align-items: center; flex-wrap: wrap; margin: 6px 0 14px;
  padding: 12px; border: 1px solid var(--line); border-radius: 13px; background: var(--bg-soft);
}
.filters label { color: var(--muted); font-size: 11px; font-weight: 800; letter-spacing: .1em; text-transform: uppercase; }
select {
  appearance: none; border: 1px solid var(--line); border-radius: 9px;
  background: var(--panel); color: var(--ink); padding: 8px 30px 8px 10px;
  font: inherit; font-size: 12px; min-width: 150px;
}
.table-wrap { overflow-x: auto; border-radius: 13px; border: 1px solid var(--line); }
table { width: 100%; border-collapse: collapse; min-width: 980px; }
th, td { text-align: left; padding: 11px 12px; border-bottom: 1px solid rgba(32, 50, 78, .7); vertical-align: top; }
th {
  color: var(--muted); font-size: 10px; letter-spacing: .12em; text-transform: uppercase;
  background: #0b1628; position: sticky; top: 0;
}
tr:last-child td { border-bottom: 0; }
tbody tr:hover { background: rgba(56, 189, 248, .035); }
td strong { display: block; font-size: 13px; }
td small { color: var(--muted); font-size: 11px; }
.badge {
  display: inline-flex; align-items: center; justify-content: center;
  min-width: 64px; padding: 4px 8px; border-radius: 999px;
  font-size: 10px; font-weight: 900; letter-spacing: .08em;
}
.badge.HIGH { color: #ffd9d9; background: rgba(239, 68, 68, .18); box-shadow: inset 0 0 0 1px rgba(239, 68, 68, .35); }
.badge.MEDIUM { color: #ffe9bf; background: rgba(245, 158, 11, .16); box-shadow: inset 0 0 0 1px rgba(245, 158, 11, .35); }
.badge.WATCH { color: #d4f3ff; background: rgba(56, 189, 248, .14); box-shadow: inset 0 0 0 1px rgba(56, 189, 248, .32); }
.badge.LOW { color: #d6ffe3; background: rgba(34, 197, 94, .14); box-shadow: inset 0 0 0 1px rgba(34, 197, 94, .32); }
.num { font-variant-numeric: tabular-nums; white-space: nowrap; }
.reason { color: #c7d7ee; font-size: 12px; min-width: 220px; }
.empty { padding: 26px; text-align: center; color: var(--muted); font-size: 13px; }
.empty code { color: var(--accent); }
.events { list-style: none; margin: 0; padding: 0; display: grid; gap: 1px; }
.events li { display: grid; grid-template-columns: 8px 1fr auto; gap: 11px; align-items: center; padding: 10px 0; border-bottom: 1px solid rgba(32, 50, 78, .65); }
.events li:last-child { border-bottom: 0; }
.events .dot { width: 7px; height: 7px; border-radius: 50%; background: var(--accent); }
.events strong { font-size: 12px; }
.events small { color: var(--muted); font-size: 11px; }
.events time { color: var(--muted); font-size: 10px; white-space: nowrap; }
.stack { display: grid; gap: 14px; }
.muted { color: var(--muted); }
.small { font-size: 12px; }
.mt { margin-top: 14px; }
.flow { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
.flow span { padding: 7px 10px; border-radius: 9px; background: var(--bg-soft); border: 1px solid var(--line); font-size: 11px; color: var(--muted); }
.flow b { color: var(--accent); font-size: 12px; }
pre {
  margin: 0; padding: 14px; border-radius: 12px; border: 1px solid var(--line);
  background: #07101f; color: #b9d8ff; font-size: 11px; overflow: auto; max-height: 360px;
}
.endpoint { display: grid; grid-template-columns: 72px 1fr; gap: 10px; padding: 10px 0; border-bottom: 1px solid rgba(32, 50, 78, .65); }
.endpoint:last-child { border-bottom: 0; }
.method { font-size: 10px; font-weight: 900; color: var(--accent); letter-spacing: .08em; }
.endpoint code { color: #d8e9ff; font-size: 12px; }
.footer { margin-top: 28px; color: var(--muted); font-size: 11px; display: flex; justify-content: space-between; gap: 14px; flex-wrap: wrap; }
.error-code { font-size: 72px; font-weight: 900; letter-spacing: -.07em; color: var(--accent); line-height: 1; }
@media (max-width: 1050px) {
  .grid-kpi { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  .grid-2 { grid-template-columns: 1fr; }
}
@media (max-width: 680px) {
  .topbar { align-items: flex-start; flex-direction: column; }
  .hero { align-items: flex-start; flex-direction: column; }
  .grid-kpi { grid-template-columns: 1fr; }
  .bar-row { grid-template-columns: 100px 1fr 30px; }
  .wrap { width: min(100% - 24px, 1320px); }
}
"""


def esc(value: Any) -> str:
    return html.escape("" if value is None else str(value), quote=True)


def fmt(value: Any, fallback: str = "—") -> str:
    if value is None or value == "":
        return fallback
    return str(value)


def _page(title: str, body: str, active: str = "dashboard", refresh: int | None = None) -> str:
    refresh_meta = f'<meta http-equiv="refresh" content="{refresh}">' if refresh else ""
    return f"""<!doctype html>
<html lang="fr">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  {refresh_meta}
  <title>{esc(title)} · AtlasFlow</title>
  <style>{CSS}</style>
</head>
<body>
  <header class="topbar">
    <a class="brand" href="/" style="color:inherit;text-decoration:none">
      <span class="brand-mark">AF</span>
      <span><strong>AtlasFlow</strong><small>2.0 · Data Engineering + MLOps</small></span>
    </a>
    <nav class="nav">
      <a class="{'active' if active == 'dashboard' else ''}" href="/">Dashboard</a>
      <a class="{'active' if active == 'observability' else ''}" href="/observability">Observabilité</a>
      <a class="{'active' if active == 'docs' else ''}" href="/docs">API &amp; commandes</a>
      <a href="/metrics">Métriques</a>
    </nav>
  </header>
  <main class="wrap">
    {body}
    <footer class="footer">
      <span>AtlasFlow 2.0 · CDC · Lakehouse · MLflow · FastAPI</span>
      <span>Basé sur le projet AtlasFlow de Jaya Chandra Kadiveti</span>
    </footer>
  </main>
</body>
</html>"""


def _risk_badge(level: str) -> str:
    level = esc((level or "WATCH").upper())
    return f'<span class="badge {level}">{level}</span>'


def _ml_badge(row: dict) -> str:
    risk = row.get("ml_risk")
    if not risk:
        return '<span class="badge LOW">N/A</span><small>non scoré</small>'
    probability = row.get("ml_probability")
    label = {"LATE": "RETARD", "WATCH": "À SURVEILLER", "LOW": "FAIBLE"}.get(risk, risk)
    tone = {"LATE": "HIGH", "WATCH": "MEDIUM", "LOW": "LOW"}.get(risk, "WATCH")
    percent = f"{probability * 100:.1f} %" if probability is not None else "—"
    return (
        f'<span class="badge {tone}">{esc(label)}</span>'
        f'<small>{esc(percent)}</small>'
    )


def _kpi(label: str, value: Any, hint: str, tone: str) -> str:
    return f"""
    <article class="card kpi {tone}">
      <div class="label">{esc(label)}</div>
      <div class="value">{esc(value)}</div>
      <div class="hint">{esc(hint)}</div>
    </article>"""


def _bar_rows(items: list[dict], label_key: str, cyan: bool = False) -> str:
    maximum = max((int(item["count"]) for item in items), default=0)
    rows = []
    for item in items:
        count = int(item["count"])
        width = (count / maximum * 100) if maximum else 0
        rows.append(
            f"""<div class="bar-row">
              <div class="bar-label" title="{esc(item[label_key])}">{esc(item[label_key])}</div>
              <div class="bar-track"><div class="bar-fill {'cyan' if cyan else ''}" style="width:{width:.1f}%"></div></div>
              <b>{count}</b>
            </div>"""
        )
    return "".join(rows) if rows else '<div class="empty">Aucune donnée.</div>'


def _legend(risk: list[dict], total: int) -> str:
    rows = []
    for item in risk:
        pct = (item["count"] / total * 100) if total else 0
        rows.append(
            f"""<div class="legend-row">
              <span class="legend-dot" style="background:{item['color']}"></span>
              <span>{esc(item['level'])} <small>· {pct:.0f}%</small></span>
              <b>{item['count']}</b>
            </div>"""
        )
    return "".join(rows)


def _donut_gradient(risk: list[dict], total: int) -> str:
    if not total:
        return "conic-gradient(#1a2a43 0 100%)"
    segments = []
    cursor = 0.0
    for item in risk:
        if not item["count"]:
            continue
        start = cursor
        cursor += item["count"] / total * 100
        segments.append(f"{item['color']} {start:.2f}% {cursor:.2f}%")
    if cursor < 100:
        segments.append(f"#1a2a43 {cursor:.2f}% 100%")
    return f"conic-gradient({', '.join(segments)})"


def _shipment_rows(rows: list[dict]) -> str:
    if not rows:
        return """<tr><td colspan="10" class="empty">
          Aucune expédition ne correspond aux filtres.<br>
          <span class="small">Lancez <code>python atlasflow.py demo</code> puis actualisez.</span>
        </td></tr>"""
    output = []
    for row in rows:
        shortage = "Oui" if row["inventory_shortage_flag"] else "Non"
        delay = row["tracking_delay_minutes"]
        delay_text = f"{delay} min" if delay not in (None, "") else "—"
        output.append(
            f"""<tr>
              <td>{_risk_badge(row['risk_level'])}</td>
              <td>{_ml_badge(row)}</td>
              <td><strong>{esc(row['shipment_id'])}</strong><small>{esc(fmt(row['order_id']))}</small></td>
              <td><strong>{esc(fmt(row['customer_name']))}</strong><small>{esc(fmt(row['destination_country']))}</small></td>
              <td>{esc(fmt(row['carrier_name']))}</td>
              <td>{esc(fmt(row['shipment_status']))}<br><small>{esc(fmt(row['latest_tracking_event_type']))}</small></td>
              <td class="num">{esc(delay_text)}</td>
              <td>{shortage}</td>
              <td class="num">{esc(row['active_disruption_count'] or 0)}</td>
              <td class="reason">{esc(fmt(row['primary_risk_reason']))}</td>
            </tr>"""
        )
    return "".join(output)


def _event_rows(events: list[dict]) -> str:
    if not events:
        return '<div class="empty">Aucun événement CDC pour le moment.</div>'
    output = []
    for event in events:
        operation = OP_LABELS.get(str(event.get("operation")), str(event.get("operation") or ""))
        quality = event.get("quality_status") or ""
        stamp = str(event.get("event_time") or "").replace("T", " ").replace("Z", "")
        output.append(
            f"""<li>
              <span class="dot" style="background:{'#22c55e' if quality == 'VALID' else '#ef4444'}"></span>
              <div><strong>{esc(event.get('source_table'))}</strong>
                <small>{esc(operation)} · {esc(fmt(event.get('entity_id')))}</small></div>
              <time>{esc(stamp[:19])}</time>
            </li>"""
        )
    return "".join(output)


def render_dashboard(data: dict[str, Any]) -> str:
    summary = data["summary"]
    status = data["status"]
    risk = data["risk"]
    ml = data.get("ml_summary", {}) or {}
    total = summary["total_shipments"]
    filters = data.get("filters", {})
    options = data.get("options", {})
    flash = data.get("flash")

    def selected(name: str, value: str) -> str:
        return " selected" if filters.get(name) == value else ""

    flash_html = f'<div class="flash">{esc(flash)}</div>' if flash else ""
    status_chip = (
        '<span class="chip"><span class="dot"></span>CDC connecté</span>'
        if status.get("connector_status") == "RUNNING"
        else '<span class="chip"><span class="dot" style="background:#f59e0b"></span>CDC à vérifier</span>'
    )

    body = f"""
    {flash_html}
    <section class="hero">
      <div>
        <p class="eyebrow">Temps réel · CDC · Lakehouse · MLOps</p>
        <h1>Le pouls de vos expéditions</h1>
        <p class="sub">Une tour de contrôle unique pour repérer les retards, les ruptures de stock,
        les disruptions actives et les expéditions qui exigent une action immédiate.</p>
      </div>
      <div class="hero-actions">
        <form method="post" action="/actions/refresh"><button class="btn secondary" type="submit">Actualiser le pipeline</button></form>
        <form method="post" action="/actions/baseline"><button class="btn" type="submit">Baseline +4</button></form>
        <form method="post" action="/actions/fault"><button class="btn danger" type="submit">Scénario incident</button></form>
      </div>
    </section>

    <section class="grid-kpi">
      {_kpi("Expéditions suivies", total, "Une ligne Gold par expédition", "cyan")}
      {_kpi("Risque élevé", summary["high_risk"], "Action prioritaire", "high")}
      {_kpi("Ruptures de stock", summary["inventory_shortages"], "ATP < quantité commandée", "medium")}
      {_kpi("Liens disruptions", summary["active_disruption_links"], "Incidents actifs liés", "green")}
      {_kpi(
          "Retards prédits (ML)",
          ml.get("predicted_late", 0) if ml.get("ml_available") else "—",
          (
              f"Modèle v{ml.get('model_version')} · probabilité moyenne "
              f"{ml.get('average_delay_probability', 0) * 100:.1f} %"
              if ml.get("ml_available")
              else "Lancez : python atlasflow.py ml score"
          ),
          "high",
      )}
    </section>

    <section class="grid-2">
      <article class="card">
        <div class="panel-head">
          <div><h2>Répartition du risque</h2><p>Priorité HIGH → MEDIUM → WATCH → LOW</p></div>
          {status_chip}
        </div>
        <div class="donut-wrap">
          <div class="donut" style="background:{_donut_gradient(risk, total)}">
            <div class="donut-center"><strong>{total}</strong><span>expéditions</span></div>
          </div>
          <div class="legend">{_legend(risk, total)}</div>
        </div>
      </article>

      <article class="card">
        <div class="panel-head">
          <div><h2>Santé du pipeline</h2><p>Outbox → Bronze → Silver → Gold</p></div>
          <span class="chip">{esc(status.get('topic'))} · {esc(status.get('partitions'))} partitions</span>
        </div>
        <div class="health">
          <div class="health-row"><span>Événements en attente (outbox)</span><b>{status['pending_outbox']}</b></div>
          <div class="health-row"><span>Bronze · enveloppes brutes</span><b>{status['bronze_rows']}</b></div>
          <div class="health-row"><span>Silver · historique normalisé</span><b>{status['silver_rows']}</b></div>
          <div class="health-row"><span>Gold · expéditions courantes</span><b>{status['gold_rows']}</b></div>
          <div class="health-row"><span>Déclencheurs CDC actifs</span><b>{status['trigger_count']}</b></div>
          <div class="health-row"><span>Dernier rafraîchissement Gold</span><b>{esc(fmt(status.get('last_gold_refresh')))}</b></div>
        </div>
      </article>
    </section>

    <section class="card mt">
      <div class="panel-head">
        <div><h2>Prédiction ML des retards</h2>
        <p>Probabilité qu'une expédition soit livrée après la date promise, calculée par le modèle champion MLflow.</p></div>
        {(
            f'<span class="chip">Modèle {esc(ml.get("model_name"))} v{esc(ml.get("model_version"))}</span>'
            if ml.get("ml_available")
            else '<span class="chip">Aucune prédiction</span>'
        )}
      </div>
      {(
        f'''
        <div class="health">
          <div class="health-row"><span>Expéditions scorées</span><b>{ml.get("predicted_shipments", 0)}</b></div>
          <div class="health-row"><span>Retards prédits</span><b>{ml.get("predicted_late", 0)}</b></div>
          <div class="health-row"><span>Probabilité moyenne</span><b>{ml.get("average_delay_probability", 0) * 100:.1f} %</b></div>
          <div class="health-row"><span>Probabilité maximale</span><b>{ml.get("max_delay_probability", 0) * 100:.1f} %</b></div>
          <div class="health-row"><span>Dernier scoring</span><b>{esc(fmt(ml.get("scored_at")))}</b></div>
        </div>
        <p class="small muted mt">La règle SQL décrit un risque déjà observé ; le ML estime un risque
        <em>avant</em> que le retard ne se produise. Les deux signaux sont affichés séparément.</p>
        '''
        if ml.get("ml_available")
        else '''
        <div class="empty">
          Le modèle n'a pas encore scoré les expéditions.<br>
          <span class="small">Exécutez <code>python atlasflow.py ml train</code> puis
          <code>python atlasflow.py ml score</code>.</span>
        </div>
        '''
      )}
    </section>

    <section class="card">
      <div class="panel-head">
        <div><h2>File d'attention</h2><p>Expéditions HIGH et MEDIUM en premier, avec la raison principale.</p></div>
        <span class="chip">{len(data['rows'])} ligne(s) affichée(s)</span>
      </div>
      <form class="filters" method="get" action="/">
        <label for="risk">Risque</label>
        <select id="risk" name="risk">
          <option value="">Tous</option>
          {''.join(f'<option value="{esc(level)}"{selected("risk", level)}>{esc(level)}</option>' for level in config.RISK_LEVELS)}
        </select>
        <label for="carrier">Transporteur</label>
        <select id="carrier" name="carrier">
          <option value="">Tous</option>
          {''.join(f'<option value="{esc(name)}"{selected("carrier", name)}>{esc(name)}</option>' for name in options.get("carriers", []))}
        </select>
        <label for="region">Région</label>
        <select id="region" name="region">
          <option value="">Toutes</option>
          {''.join(f'<option value="{esc(name)}"{selected("region", name)}>{esc(name)}</option>' for name in options.get("regions", []))}
        </select>
        <button class="btn secondary" type="submit">Filtrer</button>
        <a class="btn ghost" href="/">Réinitialiser</a>
      </form>
      <div class="table-wrap">
        <table>
          <thead><tr>
            <th>Risque</th><th>ML</th><th>Expédition</th><th>Client</th><th>Transporteur</th>
            <th>Statut</th><th>Retard</th><th>Stock</th><th>Disruptions</th><th>Raison principale</th>
          </tr></thead>
          <tbody>{_shipment_rows(data['rows'])}</tbody>
        </table>
      </div>
    </section>

    <section class="grid-2 mt">
      <article class="card">
        <div class="panel-head"><div><h2>Risque élevé par transporteur</h2><p>Où concentrer le plan d'action ?</p></div></div>
        <div class="bars">{_bar_rows(data['carriers'], 'carrier_name')}</div>
      </article>
      <article class="card">
        <div class="panel-head"><div><h2>Ruptures par région d'entrepôt</h2><p>Stock disponible à la promesse.</p></div></div>
        <div class="bars">{_bar_rows(data['regions'], 'warehouse_region', cyan=True)}</div>
      </article>
    </section>

    <section class="grid-2 mt">
      <article class="card">
        <div class="panel-head"><div><h2>Derniers événements CDC</h2><p>Chaque écriture métier devient un événement Bronze puis Silver.</p></div></div>
        <ul class="events">{_event_rows(data['events'])}</ul>
      </article>
      <article class="card">
        <div class="panel-head"><div><h2>Comment ça marche</h2><p>Le pipeline complet tient dans un seul processus Python.</p></div></div>
        <div class="flow">
          <span>SQLite</span><b>→</b><span>Triggers CDC</span><b>→</b><span>Bronze</span><b>→</b>
          <span>Silver</span><b>→</b><span>Gold</span><b>→</b><span>Dashboard</span>
        </div>
        <p class="small muted mt">Le dashboard se rafraîchit toutes les 15 secondes. Utilisez les boutons
        pour générer un événement ou rejouer le scénario d'incident sans quitter la page.</p>
        <div class="flow mt">
          <span>Python 3.11+</span><span>SQLite</span><span>http.server</span><span>0 dépendance</span>
        </div>
      </article>
    </section>
    """
    return _page("Tour de contrôle logistique", body, active="dashboard", refresh=15)


def render_observability(data: dict[str, Any]) -> str:
    status = data["status"]
    metrics = data["metrics"]
    runs = status.get("last_runs", [])
    run_rows = []
    for run in runs:
        badge = "LOW" if run["status"] == "SUCCESS" else "HIGH"
        run_rows.append(
            f"""<tr>
              <td><span class="badge {badge}">{esc(run['status'])}</span></td>
              <td><strong>{esc(run['stage'])}</strong></td>
              <td class="num">{esc(run['rows_in'])}</td>
              <td class="num">{esc(run['rows_out'])}</td>
              <td>{esc(fmt(run['finished_at']))}</td>
              <td class="reason">{esc(fmt(run['message']))}</td>
            </tr>"""
        )
    if not run_rows:
        run_rows.append('<tr><td colspan="6" class="empty">Aucune exécution enregistrée.</td></tr>')

    topics = data.get("topics", [])
    topic_rows = "".join(
        f"""<div class="health-row"><span>Partition {esc(topic['partition_id'])} · offsets
        {esc(topic['first_offset'])} → {esc(topic['last_offset'])}</span><b>{esc(topic['events'])}</b></div>"""
        for topic in topics
    ) or '<div class="empty">Aucun message publié.</div>'

    body = f"""
    <section class="hero">
      <div>
        <p class="eyebrow">Observabilité intégrée</p>
        <h1>Pipeline, métriques et journal</h1>
        <p class="sub">Prometheus, Grafana et Kafka UI sont remplacés par une page Python et un endpoint
        <code>/metrics</code> compatible Prometheus. Aucun conteneur à démarrer.</p>
      </div>
      <div class="hero-actions">
        <a class="btn secondary" href="/metrics">Voir /metrics</a>
        <a class="btn ghost" href="/">Retour au dashboard</a>
      </div>
    </section>

    <section class="grid-kpi">
      {_kpi("Événements Bronze", metrics['bronze_rows'], "Enveloppes CDC brutes", "cyan")}
      {_kpi("Lignes Silver", metrics['silver_rows'], "Historique normalisé", "medium")}
      {_kpi("Lignes Gold", metrics['gold_rows'], "État courant par expédition", "green")}
      {_kpi("Échecs pipeline", data['failures'], "Journal des exécutions", "high")}
    </section>

    <section class="grid-2">
      <article class="card">
        <div class="panel-head"><div><h2>Connecteur CDC</h2><p>Équivalent Debezium, exprimé en Python.</p></div>
          <span class="chip">{esc(status['connector_status'])}</span></div>
        <div class="health">
          <div class="health-row"><span>Sujet logique</span><b>{esc(status['topic'])}</b></div>
          <div class="health-row"><span>Partitions</span><b>{esc(status['partitions'])}</b></div>
          <div class="health-row"><span>Déclencheurs</span><b>{esc(status['trigger_count'])}</b></div>
          <div class="health-row"><span>Outbox en attente</span><b>{esc(status['pending_outbox'])}</b></div>
          <div class="health-row"><span>Dernier Gold</span><b>{esc(fmt(status['last_gold_refresh']))}</b></div>
        </div>
        <h3 class="mt">Partitions du sujet</h3>
        <div class="health mt">{topic_rows}</div>
      </article>

      <article class="card">
        <div class="panel-head"><div><h2>Configuration du connecteur</h2><p>Le JSON Debezium d'origine, converti en dictionnaire Python.</p></div></div>
        <pre>{esc(data['connector_json'])}</pre>
      </article>
    </section>

    <section class="card mt">
      <div class="panel-head"><div><h2>Journal des exécutions</h2><p>Chaque étape est horodatée et mesurée.</p></div>
        <span class="chip">{len(runs)} exécution(s) récente(s)</span></div>
      <div class="table-wrap">
        <table style="min-width:760px">
          <thead><tr><th>Statut</th><th>Étape</th><th>Entrée</th><th>Sortie</th><th>Terminé</th><th>Message</th></tr></thead>
          <tbody>{''.join(run_rows)}</tbody>
        </table>
      </div>
    </section>

    <section class="card mt">
      <div class="panel-head"><div><h2>Architecture logique</h2><p>Le même contrat Bronze → Silver → Gold, sans cluster.</p></div></div>
      <div class="flow">
        <span>7 tables SQLite</span><b>→</b><span>21 triggers CDC</span><b>→</b><span>Bronze</span><b>→</b>
        <span>Silver</span><b>→</b><span>Gold</span><b>→</b><span>HTTP dashboard</span>
      </div>
      <p class="small muted mt">Les métriques sont calculées à la demande depuis SQLite. Le endpoint
      <code>/metrics</code> peut être scrapé par Prometheus, mais n'en a pas besoin pour fonctionner.</p>
    </section>
    """
    return _page("Observabilité", body, active="observability")


def render_docs() -> str:
    endpoints = [
        ("GET", "/", "Dashboard HTML complet, filtres risk / carrier / region."),
        ("GET", "/observability", "Santé du pipeline, journal des exécutions, configuration CDC."),
        ("GET", "/api/health", "État de santé, compteurs et dernier rafraîchissement."),
        ("GET", "/api/summary", "KPI et répartition du risque."),
        ("GET", "/api/shipments", "Expéditions Gold. Filtres : risk, carrier, region."),
        ("GET", "/api/events?limit=20", "Derniers événements CDC normalisés."),
        ("GET", "/api/pipeline", "Statut, partitions et journal récent."),
        ("GET", "/api/predictions", "Dernières prédictions ML et résumé du modèle."),
        ("GET", "/metrics", "Métriques texte compatibles Prometheus."),
        ("GET", "/export/shipments.csv", "Export CSV de la table Gold."),
        ("POST", "/actions/refresh", "Rejoue Bronze → Silver → Gold."),
        ("POST", "/actions/baseline", "Génère 4 événements baseline puis les traite."),
        ("POST", "/actions/fault", "Rejoue le scénario incident SHP-008."),
    ]
    rows = "".join(
        f'<div class="endpoint"><span class="method">{method}</span><div><code>{esc(path)}</code>'
        f'<div class="small muted">{esc(description)}</div></div></div>'
        for method, path, description in endpoints
    )
    body = f"""
    <section class="hero">
      <div>
        <p class="eyebrow">Documentation intégrée</p>
        <h1>API &amp; commandes</h1>
        <p class="sub">Tout est accessible depuis le navigateur ou le terminal. Le serveur écoute
        uniquement sur <code>127.0.0.1</code> par défaut.</p>
      </div>
      <div class="hero-actions"><a class="btn secondary" href="/">Dashboard</a></div>
    </section>

    <section class="grid-2">
      <article class="card">
        <div class="panel-head"><div><h2>Endpoints HTTP</h2><p>Réponses JSON ou HTML.</p></div></div>
        {rows}
      </article>
      <article class="card">
        <div class="panel-head"><div><h2>Commandes Python</h2><p>CLI unique Typer, remplacement des scripts PowerShell.</p></div></div>
        <pre>python atlasflow.py setup
python atlasflow.py demo
python atlasflow.py serve
python atlasflow.py api
python atlasflow.py generate baseline --count 12 --seed 7
python atlasflow.py pipeline start
python atlasflow.py status
python atlasflow.py verify
python atlasflow.py validate
python atlasflow.py ml generate-history
python atlasflow.py ml train
python atlasflow.py ml evaluate
python atlasflow.py ml score
python atlasflow.py docker up --profile core</pre>
        <h3 class="mt">Exemples API</h3>
        <pre>curl http://127.0.0.1:8000/api/summary
curl http://127.0.0.1:8000/api/predictions
curl http://127.0.0.1:8100/health
curl -X POST http://127.0.0.1:8000/actions/fault</pre>
      </article>
    </section>
    """
    return _page("API & commandes", body, active="docs")


def render_error(title: str, message: str, detail: str = "") -> str:
    body = f"""
    <section class="card" style="margin-top:40px">
      <div class="error-code">!</div>
      <h1 style="font-size:30px">{esc(title)}</h1>
      <p class="sub">{esc(message)}</p>
      {f'<pre class="mt">{esc(detail)}</pre>' if detail else ''}
      <div class="hero-actions mt" style="justify-content:flex-start">
        <a class="btn" href="/">Réessayer</a>
        <a class="btn secondary" href="/docs">Voir les commandes</a>
      </div>
      <p class="small muted mt">Si la base est vide : <code>python atlasflow.py demo</code>.
      Pour repartir de zéro : <code>python atlasflow.py reset</code> puis <code>python atlasflow.py demo</code>.</p>
    </section>
    """
    return _page(title, body, active="")


def render_not_found(path: str) -> str:
    return render_error(
        "Page introuvable",
        f"La route {path} n'existe pas dans cette édition Python.",
        "Routes disponibles : /, /observability, /docs, /metrics, /api/summary, /api/shipments",
    )
