"""
Riigikogu stenogrammide ajalooline tagasivaade.

Pärib andmed 364-päevaste tükkidena (API piirang: alla aasta korraga).
Duplikaadid jäetakse vahele (ON CONFLICT DO NOTHING).

Käivitus:
    docker compose exec airflow-apiserver python /opt/airflow/scripts/riigikogu_backfill.py \
        --algus 2022-01-01 --lopp 2026-05-28
"""

import argparse
import os
import time
import uuid
from datetime import date, datetime, timedelta, timezone

import psycopg2
import requests

API_URL = "https://api.riigikogu.ee/api/steno/verbatims"
USER_AGENT = "tekstiandmete-kvaliteet-praktikum/1.0 (ELTL; kontakt: praktikum@eki.ee)"
HTTP_TIMEOUT = 60
CHUNK_PAEVI = 364


def get_connection():
    return psycopg2.connect(
        host=os.environ.get("DB_HOST", "analytics-db"),
        port=os.environ.get("DB_PORT", "5432"),
        user=os.environ.get("DB_USER", "EKI"),
        password=os.environ.get("DB_PASSWORD"),
        dbname=os.environ.get("DB_NAME", "eki_postgres"),
    )


def _doc_id_lingist(link: str) -> str:
    if not link:
        return str(uuid.uuid4())
    return link.rstrip("/").rsplit("/", 1)[-1]


def _korva_stenogramm(verbatim: dict) -> str:
    tekstid: list[str] = []
    for agenda in verbatim.get("agendaItems", []) or []:
        for sundmus in agenda.get("events", []) or []:
            if sundmus.get("type") == "SPEECH" and sundmus.get("text"):
                speaker = sundmus.get("speaker") or ""
                tekst = sundmus["text"].strip()
                if speaker:
                    tekstid.append(f"{speaker}: {tekst}")
                else:
                    tekstid.append(tekst)
    return "\n\n".join(tekstid)


def lae_vahemik(conn, algus: date, lopp: date) -> int:
    print(f"  Pärin {algus} — {lopp} ...", end=" ", flush=True)
    resp = requests.get(
        API_URL,
        params={"startDate": algus.isoformat(), "endDate": lopp.isoformat()},
        headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
        timeout=HTTP_TIMEOUT,
    )
    resp.raise_for_status()
    verbatims = resp.json()
    if not isinstance(verbatims, list):
        verbatims = verbatims.get("content") or verbatims.get("_embedded", {}).get("content") or []

    run_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc)
    sql = """
        INSERT INTO staging.riigikogu_raw
            (run_id, doc_id, pealkiri, tekst, dok_tyyp, avaldatud, allikas_url, laetud_kell)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT DO NOTHING
    """
    lisatud = 0
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO staging.pipeline_runs (run_id, fetched_at, source_name, status) VALUES (%s, %s, %s, 'running')",
            (run_id, now, "riigikogu"),
        )
        for v in verbatims:
            link = v.get("link") or ""
            doc_id = _doc_id_lingist(link)
            tekst = _korva_stenogramm(v)
            if not tekst:
                continue
            cur.execute(sql, (run_id, doc_id, v.get("title"), tekst, "stenogramm", v.get("date"), link, now))
            if cur.rowcount:
                lisatud += 1
        cur.execute(
            "UPDATE staging.pipeline_runs SET status='success', docs_added=%s, message=%s WHERE run_id=%s",
            (lisatud, f"backfill {algus}–{lopp}: {lisatud} stenogrammi", run_id),
        )
    conn.commit()
    print(f"{lisatud} uut stenogrammi")
    return lisatud


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--algus", required=True, help="Alguskuupäev (yyyy-mm-dd)")
    parser.add_argument("--lopp", required=True, help="Lõppkuupäev (yyyy-mm-dd)")
    args = parser.parse_args()

    algus = date.fromisoformat(args.algus)
    lopp = date.fromisoformat(args.lopp)

    conn = get_connection()
    kokku = 0
    tykk_algus = algus
    while tykk_algus < lopp:
        tykk_lopp = min(tykk_algus + timedelta(days=CHUNK_PAEVI), lopp)
        kokku += lae_vahemik(conn, tykk_algus, tykk_lopp)
        tykk_algus = tykk_lopp + timedelta(days=1)
        time.sleep(5)
    conn.close()
    print(f"\nKokku lisatud: {kokku} stenogrammi")


if __name__ == "__main__":
    main()
