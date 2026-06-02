# Tekstiandmete kvaliteet – Riigikogu + Rahvaalgatus + Vikipeedia → Airflow + dbt + Streamlit

Projekt ehitab otsast lõpuni andmetöövoo eestikeelse teksti regulaarseks kogumiseks avatud andmeallikatest. Projekt võtab Riigikogu API, Vikipeedia API ning Rahvaalagatus.ee API + scraper kaudu allikate eestikeelsed täistekstid ning metaandmed, salvestab need PostgreSQL andmebaasi ja näitab tulemusi Streamlit näidikulaual. Näidikulaud toob välja, kui palju uusi sõnu lisandub ajas iga allika kohta, milline on nende allikate kasutatavusprotsent ning millised on peamised kvaliteedipuudused. Andmed uuenevad vaikimisi iga päev kell 00:00.

## Äriküsimus

Kui palju unikaalset, piisavalt pikkade tervikdokumentidena kättesaadavat eestikeelset teksti on võimalik regulaarselt koguda valitud avalikest andmeallikatest?

**Mõõdikud:**
1. Uute sõnade lisandumine ajas allika kohta
2. Kasutatavuse % allika kohta (kui suur osa läbib kvaliteedikontrolli)
3. Peamised kvaliteedipuudused allika kohta (duplikaat / liiga lühike / vale keel)

## Arhitektuur

Täpsem kirjeldus: [`docs/arhitektuur.md`](docs/arhitektuur.md)

## Andmestik

| Allikas | Tüüp | Muutuvus ajas | Roll |
|---|---|---|---|
| Riigikogu API | avalik REST API (autentimine puudub) | Uueneb istungipäevadel | Põhiandmevoog – istungite dokumendid ja stenogrammid |
| Rahvaalgatus.ee API + scraper | avalik REST API (autentimine puudub) + HTML scraper | Uueneb reaalajas | Põhiandmevoog – algatuste metaandmed (API) ja täistekst (scraper) |
| Vikipeedia | avalik REST API (autentimine puudub) | Uueneb reaalajas | Põhiandmevoog – artiklite täistekstid |
| `seeds/allikad.csv` | Staatiline dbt seed | Muutub ainult kui lisandub uus allikas | Allikate nimekiri, URL-id, kogumissagedus |
| `seeds/teadaolevad_dokumendid.csv` | Staatiline dbt seed | Ei muutu pärast esimest käivitust | Olemasolevate dokumentide URL-id – duplikaatide vältimiseks esimesel ingest-käivitusel |

## Stack

| Komponent | Tööriist |
|---|---|
| Sissevõtt | Python (Airflow PythonOperator, requests, BeautifulSoup) |
| Orkestreerimine | Apache Airflow 3.1.8 |
| Transformatsioon | dbt Core 1.10 |
| Andmehoidla | PostgreSQL 16 |
| Näidikulaud | Streamlit |

## Käivitamine

```bash
# 1. Klooni repo
git clone https://github.com/eleriaedmaa/tekstiandmete_kvaliteet.git
cd tekstiandmete_kvaliteet

# 2. Kopeeri keskkonnamuutujad
cp .env.example .env
# Ava .env ja kontrolli, et väärtused on korrektsed (vaikimisi töötavad)

# 3. Käivita teenused
docker compose up -d --build

# 4. Oota ~2 minutit, kuni andmebaas ja Airflow on käivitunud
docker compose ps   # kõik teenused peaksid olema "running"

# 5. Laadi ajaloolised andmed (ühekordne samm – ~129 MB, ~2 min)
#
# Miks dump on vajalik:
# Riigikogu ja Wikipedia pipeline'id on inkrementaalsed – toovad ainult viimase 7 päeva andmed.
# Rahvaalgatus laeb küll kogu ajaloo (~1100 algatust), kuid Riigikogu ja Wikipedia ilma dumpita
# ei ole nendega ajalooliselt võrreldavad. Dump tagab, et kõigi kolme allika andmed ulatuvad
# sama kaugele.
#
# Dump uuendatakse kord kuus – kontrolli kuupäeva enne allalaadimist:
# https://eestikeeleinstituut-my.sharepoint.com/:u:/g/personal/eleri_aedmaa_eki_ee/IQA8dQ7wr9j4TLwISBZ5G7AXATGNusTKcBuXocclv3oLPmQ?e=qINfnG
#
# Ilma dumpita töötab projekt, kuid näidikulaud näitab andmeid ainult viimase 7 päeva kohta.
#
# Kopeeri allalaaditud fail projekti init/ kausta nimega 02_historical_data.sql.gz, seejärel:
docker compose cp init/02_historical_data.sql.gz analytics-db:/tmp/02_historical_data.sql.gz
docker compose exec analytics-db bash -c "gunzip -c /tmp/02_historical_data.sql.gz | psql -U EKI -d eki_postgres"

# 6. Laadi dbt seemned ja ehita mudelid
docker compose exec airflow-apiserver bash -c "cd /opt/airflow/dbt_project && dbt seed --profiles-dir . && dbt run --profiles-dir ."

# 7. Ava Airflow UI ja käivita DAG-id käsitsi
#    http://localhost:8080  (kasutaja: airflow / parool: airflow)
#    Soovituslik järjekord: riigikogu_pipeline → rahvaalgatus_pipeline → wikipedia_pipeline → dbt_pipeline

# 8. Ava näidikulaud
#    http://localhost:8501
```

## Saladused ja konfiguratsioon

Kõik paroolid on `.env` failis. Reposse läheb ainult `.env.example` – päris `.env` on `.gitignore`-s.

| Muutuja | Tähendus |
|---|---|
| `POSTGRES_USER` / `POSTGRES_PASSWORD` / `POSTGRES_DB` | Analüütika andmebaas |
| `AIRFLOW_USER` / `AIRFLOW_PASSWORD` | Airflow UI sisselogimine |
| `AIRFLOW_PORT_HOST` | Airflow UI port (vaikimisi 8080) |
| `DASHBOARD_PORT_HOST` | Streamlit port (vaikimisi 8501) |
| `DB_PORT_HOST` | PostgreSQL port hostis (vaikimisi 55432) |

## Andmevoog lühidalt

1. **Sissevõtt** – kolm Airflow DAG-i (üks allika kohta) küsivad iga päev (`@daily`) API-st uusi dokumente ja kirjutavad need `staging.{allikas}_raw` tabelisse (`ON CONFLICT DO NOTHING`).
2. **Transformatsioon** – `dbt run` ehitab kõik kolm staging vaadet, ühendab need `intermediate.int_documents` vaates, arvutab kvaliteedilipud ja sõnade arvu.
3. **Testimine** – 6 andmekvaliteedi testi kontrollivad korrektsust (`not_null`, `accepted_values`, unikaalsus, vahemik).
4. **Mart-kihi ehitus** – `marts.fct_documents` ühendab kõik dokumendid, `marts.mart_source_quality` arvutab päevased mõõdikud allika lõikes.
5. **Näidikulaud** – Streamlit loeb `marts.*` tabeleid ja näitab kogumismahtu, kasutatavust ja kvaliteedipuudusi viimase kuu lõikes.

## Andmevoog

```mermaid
flowchart LR
    subgraph allikad[Andmeallikad]
        rk[Riigikogu API]
        ra[Rahvaalgatus API + scraper]
        wp[Wikipedia API]
    end

    subgraph staging[Staging]
        rk_raw[(riigikogu_raw)]
        ra_raw[(rahvaalgatus_raw)]
        wp_raw[(wikipedia_raw)]
    end

    subgraph transform[Transformatsioon - dbt]
        int[int_documents]
        fct[(fct_documents)]
        quality[(mart_source_quality)]
    end

    seed[seeds/teadaolevad_dokumendid.csv] -->|"ühekordne migratsioon"| rk_raw
    seed -->|"ühekordne migratsioon"| ra_raw
    seed -->|"ühekordne migratsioon"| wp_raw
    rk -->|Airflow @daily| rk_raw
    ra -->|Airflow @daily| ra_raw
    wp -->|Airflow @daily| wp_raw
    rk_raw --> int
    ra_raw --> int
    wp_raw --> int
    int --> fct
    int --> quality
    fct --> dashboard[Streamlit näidikulaud]
    quality --> dashboard
```

Täpsem kirjeldus: [`docs/arhitektuur.md`](docs/arhitektuur.md)

## Andmekvaliteedi testid

Projekt kontrollib järgmist:

1. `stg_*` – `doc_id` ja `tekst` ei ole NULL
2. `int_documents` – `is_long_enough`, `is_estonian`, `is_not_duplicate` on 0 või 1
3. `int_documents` – `word_count` ei ole NULL ja ≥ 0
4. `fct_documents` – `(allikas, doc_id)` paar on unikaalne
5. `fct_documents` – `allikas` on lubatud väärtuste hulgas
6. `mart_source_quality` – `kasutatavuse_pct` jääb vahemikku 0–100

Testide käivitamine ja tulemused: `dbt test` Airflow `dbt_pipeline` DAG-i kaudu (käivitub automaatselt pärast `dbt run`) või käsitsi:
```bash
docker compose exec airflow-apiserver bash -c "cd /opt/airflow/dbt_project && dbt test --profiles-dir ."
```

## Projekti struktuur

```
.
├── compose.yml
├── .env.example
├── .gitignore
├── Dockerfile.dashboard
├── airflow/
│   └── dags/
│       ├── riigikogu_pipeline.py
│       ├── rahvaalgatus_pipeline.py
│       ├── wikipedia_pipeline.py
│       └── dbt_pipeline.py
├── dbt_project/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── seeds/
│   │   ├── allikad.csv
│   │   └── teadaolevad_dokumendid.csv
│   ├── models/
│   │   ├── staging/
│   │   ├── intermediate/
│   │   └── marts/
│   └── macros/
│       └── generate_schema_name.sql
├── dashboard/
│   └── app.py
├── init/
│   ├── 01_create_schemas.sql
│   └── 02_historical_data.sql.gz
├── scripts/
│   └── migrate_seed_to_staging.py
└── docs/
    ├── arhitektuur.md
    └── progress.md
```

## Streamlit näidikulaud

Näidikulaud käivitub automaatselt koos teiste teenustega (`docker compose up`) ja on kättesaadav aadressil **http://localhost:8501**.

Andmebaasi ühendus tuleb `.env` muutujatest – eraldi seadistamist ei ole vaja. Kui DAG on vähemalt korra edukalt läbi jooksnud ja dbt mudelid on ehitatud, näitab näidikulaud:

- **KPI kaardid** – viimase kuu lisandunud sõnad, kasutatavad sõnad, viimasel päeval lisandunud sõnad ja keskmine kasutatavus (kõik viimase kuu kohta)
- **Diagramm 1** – uute sõnade lisandumine päevas allika kohta (viimane kuu); ajaloolise kuuvaate saab lahti klõpsates "Vaata kogu ajalugu" – seal on näha ka kogu ajaloo KPI-d
- **Diagramm 2** – kasutatavuse % allika ja päeva lõikes (viimane kuu)
- **Diagramm 3** – peamised kvaliteedipuudused allika kohta (sektordiagramm, viimane kuu)

## dbt käsud (käsitsi käivitamiseks)

```bash
docker compose exec airflow-apiserver bash
cd /opt/airflow/dbt_project

dbt seed --profiles-dir .         # laadib seemned (allikad, teadaolevad_dokumendid)
dbt run --profiles-dir .          # käivitab kõik mudelid
dbt test --profiles-dir .         # käivitab kvaliteeditestid
dbt docs generate --profiles-dir .  # genereerib dokumentatsiooni
```

## Privaatsus

Projekt kasutab ainult avalikke andmeid. Isikuandmeid ei koguta. Rahvaalgatus.ee `robots.txt` lubab scraping (`Disallow:` ilma väärtuseta).

## Kokkuvõte, puudused ja võimalikud edasiarendused

**Kokkuvõte:**
- Pipeline töötab end-to-end: Airflow → staging → dbt → Streamlit
- dbt testid kontrollivad andmekvaliteeti automaatselt iga käivituse lõpus
- Airflow käivitab töövoo automaatselt iga päev (`@daily`)
- Streamlit loeb `mart_*` tabelit ning kuvab sõnade lisandumist ajas, kasutatavuse % ja kvaliteedipuudusi

**Puudused:**
- Täpitähed ning tüüpilised eestikeelsed sõnad (ja|on|ei|see|kuid|või) ei ole ilmselt piisavad eesti keele kontrollimiseks
- Riigikogu andmeallikas uueneb igapäevaselt, kuid istungipäevadel välisel ajal ei pruugi uusi andmeid lisanduda
- Rahvaalgatus.ee andmeallikas uueneb aeglaselt, st igapäevaselt ei pruugi tulla uusi algatusi/andmeid
- Rahvaalgatus.ee pipeline laeb iga käivitusega kõik ~1100 algatust uuesti – API ei võimalda kuupäevapõhist filtreerimist, mistõttu inkrementaalne laadimine pole otseselt teostatav
- Rahvaalgatus.ee on võimalik aktiveerida tõlge teise keelde. Kui algatus on tehtud muus kui eesti keeles ning eestikeelne automaattõlge on aktiveeritud, siis seda tõlget scraper ei tuvasta ning andmevoogu ei lisa

**Mis edasi:**
- Lisada rohkem algallikaid
- Kasutada eesti keele kontrollimiseks mitte täpitähti ning tüüpilisi sõnu, vaid Pythoni teeke (nt langdetect)
- Duplikaatide rangem kontroll: mitte ainult täistekstide duplikaadid, vaid ka duplikaatide tuvastamine lausete ja fraaside tasandil tekstimassiivi sees
- Kontrollmehhanism, mis tuvastab ning võtab sisse eestikeelse teksti ka siis, kui see on automaattõlgitud (rahvaalgatus.ee probleem). Automaattõlke kvaliteedikontroll (eraldi paralleelne andmetöövoog)
- Rahvaalgatus.ee inkrementaalne laadimine – praegu laetakse kõik algatused iga kord uuesti; lahendus eeldab kas API muutust (loomiskuupäeva lisamine) või DB-põhist duplikaadikontrolli
- Ajaloolise dumpi automaatne uuendamine – praegu uuendatakse käsitsi kord kuus; võiks olla ajastatud skript

## Meeskond

| Liige | Roll | Vastutus |
|---|---|---|
| Eleri | Andmeallika ja transformatsioonide omanik | Kirjutab sissevõtu loogika Riigikogu API najal (ühtlasi kontrollib, kas API töötab), transformatsioonid, Airflow DAG-id, seadistab Dockeri |
| Evelin | Kvaliteedi omanik | Kontrollib rahvaalgatus.ee APIt, kirjutab dbt kvaliteeditestid ja kontrollib nende tööd |
| Liis | Näidikulaua omanik | Kontrollib Vikipeedia APIt, valmistab ette staatilise andmetabeli olemasolevate andmetega, vastutab näidikulaua vaadete eest |
