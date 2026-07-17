"""Colector incremental de series de interés de búsqueda.

Lee entidades pendientes desde Postgres (Neon), consulta la serie de interés
de las últimas ~13 semanas para lotes pequeños y guarda el resultado. Pensado
para ejecutarse periódicamente (cron) y avanzar de a poco, respetando límites
de tasa: cada corrida procesa unos pocos lotes y termina; la siguiente sigue
donde quedó (idempotente por la restricción UNIQUE).

Configuración por variables de entorno:
  NEON_URL         cadena de conexión Postgres (obligatoria; nunca en el código)
  GEO              geo del interés (por defecto 'GLOBAL' == mundial)
  BATCHES_PER_RUN  cuántos lotes de 5 procesar por corrida (def. 6)
  SLEEP_SECONDS    espera entre lotes (def. 25)
  WINDOW_START / WINDOW_END  ventana YYYY-MM-DD (def. últimos ~90 días)
  SPLIT_DATE       fecha que separa 'pre' de 'during' (def. WINDOW_START+54d)
  HTTP_PROXY / HTTPS_PROXY  opcional, para IP residencial
"""

import json
import os
import sys
import time
from datetime import date, datetime, timedelta

# Compatibilidad urllib3 2.x <-> pytrends.
import urllib3.util.retry as _retry_mod
_orig = _retry_mod.Retry.__init__


def _patched(self, *a, **k):
    if "method_whitelist" in k:
        k["allowed_methods"] = k.pop("method_whitelist")
    return _orig(self, *a, **k)


_retry_mod.Retry.__init__ = _patched

import psycopg2  # noqa: E402
import psycopg2.extras  # noqa: E402
from pytrends.request import TrendReq  # noqa: E402

GEO_MAP = {"GLOBAL": "", "AR": "AR"}


def cfg(name, default):
    return os.environ.get(name, default)


def windows():
    end = cfg("WINDOW_END", "") or date.today().isoformat()
    start = cfg("WINDOW_START", "") or (date.fromisoformat(end) - timedelta(days=90)).isoformat()
    split = cfg("SPLIT_DATE", "") or (date.fromisoformat(start) + timedelta(days=54)).isoformat()
    return start, end, split


def connect():
    url = os.environ.get("NEON_URL")
    if not url:
        print("ERROR: falta NEON_URL", file=sys.stderr)
        sys.exit(1)
    return psycopg2.connect(url, sslmode="require")


def pending(conn, geo, wstart, wend, limit):
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT e.id, e.label FROM entities e
            WHERE NOT EXISTS (
                SELECT 1 FROM interest_series s
                WHERE s.entity_id = e.id AND s.geo = %s
                  AND s.window_start = %s AND s.window_end = %s
            )
            ORDER BY e.id
            LIMIT %s
            """,
            (geo, wstart, wend, limit),
        )
        return cur.fetchall()


def save(conn, rows):
    with conn.cursor() as cur:
        psycopg2.extras.execute_batch(
            cur,
            """
            INSERT INTO interest_series
              (entity_id, geo, window_start, window_end, pre_mean, during_mean,
               lift, peak, peak_date, series)
            VALUES (%(entity_id)s, %(geo)s, %(ws)s, %(we)s, %(pre)s, %(during)s,
                    %(lift)s, %(peak)s, %(peak_date)s, %(series)s)
            ON CONFLICT (entity_id, geo, window_start, window_end) DO NOTHING
            """,
            rows,
        )
    conn.commit()


def compute(series_df, player, split):
    s = series_df[player]
    idx = s.index.strftime("%Y-%m-%d")
    pre = s[idx < split]
    during = s[idx >= split]
    pre_mean = float(pre.mean()) if len(pre) else 0.0
    during_mean = float(during.mean()) if len(during) else 0.0
    lift = round(during_mean / pre_mean, 3) if pre_mean > 0 else None
    return {
        "pre": round(pre_mean, 3),
        "during": round(during_mean, 3),
        "lift": lift,
        "peak": int(s.max()),
        "peak_date": s.idxmax().date().isoformat(),
        "series": json.dumps({d: int(v) for d, v in zip(idx, s.tolist())}),
    }


def main():
    geo = cfg("GEO", "GLOBAL")
    geo_code = GEO_MAP.get(geo, "")
    batches_per_run = int(cfg("BATCHES_PER_RUN", "6"))
    sleep_s = int(cfg("SLEEP_SECONDS", "25"))
    wstart, wend, split = windows()
    timeframe = f"{wstart} {wend}"
    print(f"geo={geo} ventana={timeframe} split={split} lotes/corrida={batches_per_run}")

    conn = connect()
    todo = pending(conn, geo, wstart, wend, batches_per_run * 5)
    print(f"pendientes en esta corrida: {len(todo)}")
    if not todo:
        print("nada pendiente; fin.")
        return

    pt = TrendReq(hl="en-US", tz=0, retries=2, backoff_factor=1.0)
    for i in range(0, len(todo), 5):
        batch = todo[i:i + 5]
        labels = [b[1] for b in batch]
        try:
            pt.build_payload(kw_list=labels, timeframe=timeframe, geo=geo_code)
            df = pt.interest_over_time()
            if df is None or df.empty:
                print(f"  lote {i//5+1}: vacío ({labels})")
                continue
            rows = []
            for eid, label in batch:
                if label not in df.columns:
                    continue
                m = compute(df, label, split)
                rows.append({"entity_id": eid, "geo": geo, "ws": wstart, "we": wend,
                             "pre": m["pre"], "during": m["during"], "lift": m["lift"],
                             "peak": m["peak"], "peak_date": m["peak_date"], "series": m["series"]})
            save(conn, rows)
            print(f"  lote {i//5+1}: guardados {len(rows)} ({labels})")
        except Exception as exc:  # noqa: BLE001
            print(f"  lote {i//5+1}: {type(exc).__name__}: {exc} -> corto la corrida (sigue el próximo cron)")
            break
        time.sleep(sleep_s)

    conn.close()
    print("corrida terminada.")


if __name__ == "__main__":
    main()
