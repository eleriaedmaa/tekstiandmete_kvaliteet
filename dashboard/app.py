"""Streamlit näidikulaud tekstiandmete kvaliteedi mõõdikuteks."""

from __future__ import annotations

import os

import altair as alt
import pandas as pd
import psycopg2
import streamlit as st

try:
    from streamlit_autorefresh import st_autorefresh
except ImportError:
    st_autorefresh = None


st.set_page_config(
    page_title="Tekstiandmete kvaliteet",
    layout="wide",
)

ALLIKA_NIMED = {
    "riigikogu":    "Riigikogu",
    "rahvaalgatus": "Rahvaalgatus.ee",
    "wikipedia":    "Eesti Wikipedia",
}
ALLIKA_VARVID = {
    "riigikogu":    "#D33857",
    "rahvaalgatus": "#F4E448",
    "wikipedia":    "#3383E4",
}
PUUDUSE_NIMED = {
    "liiga_lyhike":   "Liiga lühike",
    "vale_keel":      "Vale keel",
    "duplikaat":      "Duplikaat",
    "puudus_puudub":  "Puudusi pole",
}
GRAAFIKU_ALGUS = pd.Timestamp.now().normalize() - pd.DateOffset(months=1)


def get_int_env(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, str(default)))
    except ValueError:
        return default


def get_connection():
    return psycopg2.connect(
        host=os.environ.get("DB_HOST", "analytics-db"),
        port=os.environ.get("DB_PORT", "5432"),
        user=os.environ.get("DB_USER", "praktikum"),
        password=os.environ.get("DB_PASSWORD"),
        dbname=os.environ.get("DB_NAME", "praktikum"),
    )


def load_df(query: str) -> pd.DataFrame:
    with get_connection() as conn:
        return pd.read_sql_query(query, conn)


auto_refresh = get_int_env("DASHBOARD_AUTOREFRESH_SECONDS", 60)
if auto_refresh > 0 and st_autorefresh is not None:
    st_autorefresh(interval=auto_refresh * 1000, key="autorefresh")

if st.sidebar.button("Värskenda vaade"):
    st.rerun()

st.title("Tekstiandmete kvaliteet — kogumismõõdikud")
st.caption("Andmeallikad: Riigikogu, Rahvaalgatus.ee, Eesti Wikipedia")

try:
    quality = load_df(
        """
        SELECT
            allikas,
            laetud_kuupaev,
            dokumente_kokku,
            sonu_kokku,
            sonu_kasutatav,
            kasutatavuse_pct,
            liiga_lyhike_pct,
            vale_keel_pct,
            duplikaat_pct,
            peamine_kvaliteedipuudus
        FROM marts.mart_source_quality
        ORDER BY laetud_kuupaev, allikas
        """
    )
    docs = load_df(
        """
        SELECT allikas, laetud_kuupaev, word_count, kasutatav, peamine_pohjus
        FROM marts.fct_documents
        """
    )
    katvus = load_df(
        """
        SELECT allikas, avaldatud_kuupaev, dokumente_kokku, sonu_kokku, sonu_kasutatav, kasutatavuse_pct
        FROM marts.mart_avaldamise_katvus
        WHERE avaldatud_kuupaev >= '2018-06-01'
        ORDER BY avaldatud_kuupaev, allikas
        """
    )
    runs = load_df(
        """
        SELECT run_id::text AS run_id, source_name, fetched_at, status, docs_added, message
        FROM staging.pipeline_runs
        ORDER BY fetched_at DESC
        LIMIT 20
        """
    )
except Exception as exc:
    st.error(
        f"Ei õnnestunud lugeda andmebaasi: {exc}\n\n"
        "Kontrolli, et Airflow DAG-id on käivitunud ja dbt run + dbt test on edukalt läbinud."
    )
    st.stop()

if quality.empty:
    st.warning(
        "Andmeid ei ole veel laaditud. Käivita Airflow UI-s järjest "
        "`riigikogu_pipeline`, `rahvaalgatus_pipeline`, `wikipedia_pipeline` "
        "ja seejärel `dbt_pipeline`."
    )
    st.stop()

quality["laetud_kuupaev"] = pd.to_datetime(quality["laetud_kuupaev"]).dt.normalize()
quality["allikas_nimi"] = quality["allikas"].map(ALLIKA_NIMED).fillna(quality["allikas"])
quality["laetud_kuupaev_str"] = quality["laetud_kuupaev"].dt.strftime("%d.%m.%Y")

if not katvus.empty:
    katvus["avaldatud_kuupaev"] = pd.to_datetime(katvus["avaldatud_kuupaev"]).dt.normalize()
    katvus["allikas_nimi"] = katvus["allikas"].map(ALLIKA_NIMED).fillna(katvus["allikas"])

# --- KPI kaardid (graafiku perioodi põhised) ---
if not katvus.empty:
    periood = katvus[katvus["avaldatud_kuupaev"] >= GRAAFIKU_ALGUS]
    viimane_avaldatud_kpv = periood["avaldatud_kuupaev"].max()

    sonu_kokku_periood = int(periood["sonu_kokku"].sum())
    sonu_kasutatav_periood = int(periood["sonu_kasutatav"].sum())
    sonu_viimane_paev = int(
        periood[periood["avaldatud_kuupaev"] == viimane_avaldatud_kpv]["sonu_kasutatav"].sum()
    )
    kasutatavus_periood = (
        periood["sonu_kasutatav"].sum() / periood["sonu_kokku"].sum() * 100
        if periood["sonu_kokku"].sum() > 0 else 0
    )

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Lisandunud sõnu", f"{sonu_kokku_periood:,}".replace(",", " "))
    k2.metric("Kasutatavaid sõnu", f"{sonu_kasutatav_periood:,}".replace(",", " "))
    k3.metric("Viimasel päeval lisandunud sõnu", f"{sonu_viimane_paev:,}".replace(",", " "))
    k4.metric("Keskmine kasutatavus", f"{kasutatavus_periood:.1f}%")

# --- Mõõdik 1: sõnade lisandumine ajas (päevade lõikes) ---
st.subheader("Uute sõnade lisandumine päevas allika kohta")

if not katvus.empty:
    moodik1 = katvus[katvus["avaldatud_kuupaev"] >= GRAAFIKU_ALGUS].copy()
    moodik1["avaldatud_kuupaev_str"] = moodik1["avaldatud_kuupaev"].dt.strftime("%d.%m.%Y")
    sonad_ajas = (
        alt.Chart(moodik1)
        .mark_bar()
        .encode(
            x=alt.X("avaldatud_kuupaev_str:O", title="Kuupäev",
                    sort=moodik1["avaldatud_kuupaev_str"].tolist(),
                    axis=alt.Axis(labelAngle=-45)),
            y=alt.Y("sonu_kasutatav:Q", title="Kasutatavad sõnad", stack="zero"),
            color=alt.Color(
                "allikas_nimi:N",
                title="Allikas",
                scale=alt.Scale(
                    domain=list(ALLIKA_NIMED.values()),
                    range=[ALLIKA_VARVID[k] for k in ALLIKA_NIMED.keys()],
                ),
            ),
            tooltip=[
                alt.Tooltip("avaldatud_kuupaev_str:O", title="Kuupäev"),
                alt.Tooltip("allikas_nimi:N", title="Allikas"),
                alt.Tooltip("dokumente_kokku:Q", title="Dokumente"),
                alt.Tooltip("sonu_kasutatav:Q", title="Kasutatavaid sõnu"),
            ],
        )
        .properties(height=300)
    )
    st.altair_chart(sonad_ajas, use_container_width=True)

    with st.expander("Vaata kogu ajalugu (kuude lõikes)"):
        sonu_kokku_koik = int(katvus["sonu_kokku"].sum())
        sonu_kasutatav_koik = int(katvus["sonu_kasutatav"].sum())
        kasutatavus_koik = (
            katvus["sonu_kasutatav"].sum() / katvus["sonu_kokku"].sum() * 100
            if katvus["sonu_kokku"].sum() > 0 else 0
        )
        h1, h2, h3 = st.columns(3)
        h1.metric("Kokku kogutud sõnu (kogu ajalugu)", f"{sonu_kokku_koik:,}".replace(",", " "))
        h2.metric("Kasutatavaid sõnu (kogu ajalugu)", f"{sonu_kasutatav_koik:,}".replace(",", " "))
        h3.metric("Keskmine kasutatavus (kogu ajalugu)", f"{kasutatavus_koik:.1f}%")

        katvus["kuu"] = katvus["avaldatud_kuupaev"].dt.to_period("M").astype(str)
        katvus_kuu = (
            katvus.groupby(["allikas_nimi", "kuu"], as_index=False)
            .agg(sonu_kasutatav=("sonu_kasutatav", "sum"), dokumente_kokku=("dokumente_kokku", "sum"))
        )
        katvus_diagramm = (
            alt.Chart(katvus_kuu)
            .mark_bar()
            .encode(
                x=alt.X("kuu:O", title="Kuu", axis=alt.Axis(labelAngle=-45)),
                y=alt.Y("sonu_kasutatav:Q", title="Kasutatavad sõnad", stack="zero"),
                color=alt.Color(
                    "allikas_nimi:N",
                    title="Allikas",
                    scale=alt.Scale(
                        domain=list(ALLIKA_NIMED.values()),
                        range=[ALLIKA_VARVID[k] for k in ALLIKA_NIMED.keys()],
                    ),
                ),
                tooltip=[
                    alt.Tooltip("kuu:O", title="Kuu"),
                    alt.Tooltip("allikas_nimi:N", title="Allikas"),
                    alt.Tooltip("dokumente_kokku:Q", title="Dokumente"),
                    alt.Tooltip("sonu_kasutatav:Q", title="Kasutatavaid sõnu"),
                ],
            )
            .properties(height=300)
        )
        st.altair_chart(katvus_diagramm, use_container_width=True)

# --- Mõõdik 2: kasutatavuse % ---
st.subheader("Kasutatavuse % allika kohta")

if not katvus.empty:
    moodik2 = katvus[katvus["avaldatud_kuupaev"] >= GRAAFIKU_ALGUS].copy()
    moodik2["avaldatud_kuupaev_str"] = moodik2["avaldatud_kuupaev"].dt.strftime("%d.%m.%Y")
    kasutatavus = (
        alt.Chart(moodik2)
        .mark_bar()
        .encode(
            x=alt.X("avaldatud_kuupaev_str:O", title="Kuupäev",
                    sort=moodik2["avaldatud_kuupaev_str"].tolist(),
                    axis=alt.Axis(labelAngle=-45)),
            y=alt.Y("kasutatavuse_pct:Q", title="Kasutatavus %", scale=alt.Scale(domain=[0, 100])),
            color=alt.Color(
                "allikas_nimi:N",
                title="Allikas",
                scale=alt.Scale(
                    domain=list(ALLIKA_NIMED.values()),
                    range=[ALLIKA_VARVID[k] for k in ALLIKA_NIMED.keys()],
                ),
            ),
            xOffset=alt.XOffset("allikas_nimi:N"),
            tooltip=[
                alt.Tooltip("avaldatud_kuupaev_str:O", title="Kuupäev"),
                alt.Tooltip("allikas_nimi:N", title="Allikas"),
                alt.Tooltip("kasutatavuse_pct:Q", title="Kasutatavus %", format=".1f"),
                alt.Tooltip("dokumente_kokku:Q", title="Dokumente"),
            ],
        )
        .properties(height=280)
    )
    st.altair_chart(kasutatavus, use_container_width=True)

# --- Mõõdik 3: peamised kvaliteedipuudused ---
st.subheader("Peamised kvaliteedipuudused allika kohta")

if not docs.empty:
    docs["laetud_kuupaev"] = pd.to_datetime(docs["laetud_kuupaev"]).dt.normalize()
    docs = docs[docs["laetud_kuupaev"] >= GRAAFIKU_ALGUS]
    docs["allikas_nimi"] = docs["allikas"].map(ALLIKA_NIMED).fillna(docs["allikas"])
    docs["puuduse_nimi"] = docs["peamine_pohjus"].map(PUUDUSE_NIMED).fillna(docs["peamine_pohjus"])
    tegelikud_puudused = [k for k in PUUDUSE_NIMED if k != "puudus_puudub"]
    puudused = (
        docs[docs["peamine_pohjus"].isin(tegelikud_puudused)]
        .groupby(["allikas_nimi", "puuduse_nimi"])
        .size()
        .reset_index(name="arv")
    )
    puuduste_diagramm = (
        alt.Chart(puudused)
        .mark_arc()
        .encode(
            theta=alt.Theta("arv:Q"),
            color=alt.Color(
                "puuduse_nimi:N",
                title="Puudus",
                scale=alt.Scale(
                domain=["Liiga lühike", "Vale keel", "Duplikaat"],
                range=["#4ED09E", "#DE6464", "#9467BD"]
                )
            ),
            tooltip=[
                alt.Tooltip("puuduse_nimi:N", title="Puudus"),
                alt.Tooltip("allikas_nimi:N", title="Allikas"),
                alt.Tooltip("arv:Q", title="Dokumente"),
            ],
        )
        .properties(height=250)
        .facet(
            facet=alt.Facet("allikas_nimi:N", title=None),
            columns=3,
        )
    )
    st.altair_chart(puuduste_diagramm, use_container_width=True)

