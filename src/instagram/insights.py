import html
import os
import sys
import time
import traceback
from datetime import datetime
from pathlib import Path

from dotenv import load_dotenv
from src.core.emailer import send_email

ROOT_DIR = Path(__file__).resolve().parents[2]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

MUTED = "#6b7280"
BORDER = "#e5e7eb"
# colonne della tabella mensile: chiave, intestazione, decimali, suffisso
COLUMNS = (
    ("posts", "Post", 0, ""),
    ("reach", "Copertura", 0, ""),
    ("views", "Visualizz.", 0, ""),
    ("saved", "Salvataggi", 1, ""),
    ("shares", "Condivisioni", 1, ""),
    ("saveRate", "Salvati", 2, "%"),
    ("shareRate", "Condivisi", 2, "%"),
    ("engagementRate", "Interazioni", 2, "%"),
)
LEGEND = (
    ("Copertura", "account diversi che hanno visto il post"),
    ("Visualizz.", "volte in cui il post e' stato mostrato (anche piu' volte alla stessa persona)"),
    ("Salvati / Condivisi / Interazioni %", "salvataggi, condivisioni e interazioni totali (like, commenti, salvataggi, "
                                            "condivisioni) in percentuale sulla copertura"),
)


def esc(value) -> str:
    return html.escape(str(value), quote=True)


def fmt(value, decimals: int, suffix: str = "") -> str:
    """Numero all'italiana: 1.389 / 4,5 / 0,32%."""
    if value is None:
        return "-"
    return f"{value:,.{decimals}f}".replace(",", "_").replace(".", ",").replace("_", ".") + suffix


def summary_html(summary: dict) -> str:
    """Tabella delle medie per pipeline a 7 giorni, con il valore migliore di ogni colonna in grassetto."""
    rows, month, days = summary["rows"], summary["month"], summary["checkpoint"][1:]
    covered = sum(r["posts"] for r in rows)
    intro = (f"Medie per post a <b>{days} giorni</b> dalla pubblicazione, per tipo di contenuto, dalla copertura piu' alta. "
             f"Post pubblicati nel mese: <b>{summary['posts']}</b>, con dati a {days} giorni: <b>{covered}</b>.")
    if covered < summary["posts"]:
        intro += (f" <span style='color:{MUTED}'>I post degli ultimi giorni del mese non hanno ancora {days} giorni "
                  "e non sono nella tabella.</span>")
    if not rows:
        return f"<h2 style='margin:0 0 8px'>Instagram {esc(month)}</h2><p>{intro}</p>"
    best = {key: max((r[key] for r in rows if r.get(key) is not None), default=None) for key, *_ in COLUMNS[1:]}
    cell = f"padding:6px 10px;border-bottom:1px solid {BORDER};text-align:right;white-space:nowrap"
    head = f"<th style='{cell};text-align:left'>Pipeline</th>" + "".join(
        f"<th style='{cell}'>{esc(label)}</th>" for _, label, *_ in COLUMNS)
    body = []
    for r in rows:
        name = r["pipeline"].replace("_", " ").capitalize()
        tds = [f"<td style='{cell};text-align:left'>{esc(name)}</td>"]
        for key, _, decimals, suffix in COLUMNS:
            text = esc(fmt(r.get(key), decimals, suffix))
            tds.append(f"<td style='{cell}'>{f'<b>{text}</b>' if key in best and r.get(key) == best[key] else text}</td>")
        body.append(f"<tr>{''.join(tds)}</tr>")
    legend = "".join(f"<li><b>{esc(k)}</b>: {esc(v)}</li>" for k, v in LEGEND)
    return (
        f"<h2 style='margin:0 0 8px'>Instagram {esc(month)}</h2><p>{intro}</p>"
        f"<table cellpadding='0' cellspacing='0' border='0' style='border-collapse:collapse;font-size:14px'>"
        f"<thead><tr style='background:#f9fafb'>{head}</tr></thead><tbody>{''.join(body)}</tbody></table>"
        f"<p style='color:{MUTED};font-size:13px'>In grassetto il valore migliore di ogni colonna. "
        "Le medie su 1-2 post sono poco indicative.</p>"
        f"<ul style='color:{MUTED};font-size:13px;padding-left:18px'>{legend}</ul>"
    )


def failures_html(failures: list[dict]) -> str:
    """Post cancellati da Instagram (raggruppati, non si richiedono piu') e altri errori, uno per riga."""
    missing, others = {}, []
    for f in failures:
        if f["mediaNotFound"]:
            missing.setdefault(f["post"], []).append(f["checkpoint"])
        else:
            others.append(f)
    parts = []
    if missing:
        items = "".join(f"<li>{esc(post)}</li>" for post in missing)
        parts.append("<h3 style='margin:16px 0 4px'>Post non piu' trovati su Instagram</h3>"
                     "<p style='margin:0'>Cancellati da Instagram (o con un id non valido): le statistiche non si "
                     f"possono leggere e da oggi non vengono piu' richieste.</p><ul>{items}</ul>")
    if others:
        items = "".join(f"<li>{esc(f['post'])} <span style='color:{MUTED}'>(a {esc(f['checkpoint'][1:])} giorni)</span>: "
                        f"{esc(f['error'])}</li>" for f in others[:30])
        parts.append(f"<h3 style='margin:16px 0 4px'>Richieste non riuscite: {len(others)}</h3>"
                     f"<p style='margin:0'>Si riprova domani.</p><ul>{items}</ul>")
    return "".join(parts)


def subject_for(result: dict) -> str:
    if result["summaryData"]:
        return f"📊 [INSTAGRAM] Insights {result['summaryData']['month']}"
    others = sum(1 for f in result["failures"] if not f["mediaNotFound"])
    if others:
        return f"⚠️ [INSTAGRAM] Insights: {others} richieste non riuscite"
    return "ℹ️ [INSTAGRAM] Insights: post non piu' trovati su Instagram"


if __name__ == "__main__":
    load_dotenv(ROOT_DIR / ".env.local")
    load_dotenv(ROOT_DIR / ".env")
    load_dotenv()

    start_time = time.time()
    start_dt = datetime.now()
    # in locale (DEBUG_LOCAL_ONLY) nessuna scrittura su MongoDB e niente mail
    local_only = os.getenv("DEBUG_LOCAL_ONLY", "").strip().lower() in {"1", "true", "yes", "on"}

    try:
        from private_providers.instagram import fetchInstagramInsights as insights

        print("[Orchestrator] Starting Instagram insights workflow")
        result = insights.main()
        print(f"[Orchestrator] Insights workflow completed: {result['fetched']} saved, {result['failed']} failed")
        # mail solo con il riepilogo mensile o con errori: nei giorni normali il job e' silenzioso
        if local_only or not (result["summaryData"] or result["failures"]):
            sys.exit(0)

        elapsed = time.time() - start_time
        body = (summary_html(result["summaryData"]) if result["summaryData"] else "") + failures_html(result["failures"])
        body += (f"<p style='color:{MUTED};font-size:12px;margin-top:24px'>Avvio {start_dt:%Y-%m-%d %H:%M} · "
                 f"durata {elapsed:.0f} s · statistiche lette oggi: {result['fetched']}</p>")
        send_email(subject_for(result), f"<div style='font-family:Arial,sans-serif;color:#111827'>{body}</div>")
    except Exception as e:
        if not local_only:
            send_email("🚫 [INSTAGRAM] Insights workflow failed", f"<pre>{esc(traceback.format_exc())}</pre>")
        print(f"\nFatal Error: {e}", file=sys.stderr)
        sys.exit(1)
