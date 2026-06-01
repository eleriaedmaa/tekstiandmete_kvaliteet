-- Wikipedia toorandmete puhastamine.
-- Iga artikli kõige uuem versioon (revid järgi), et statistikasse ei läheks mitu versiooni.
-- Välistab backfill-artiklid (doc_id LIKE 'seed_%'), mis migratsiooniskriptiga lisati.

with viimased as (
    select *,
        row_number() over (
            partition by allikas_url
            order by revid desc
        ) as rn
    from {{ source('staging', 'wikipedia_raw') }}
    where tekst is not null
      and length(trim(tekst)) > 0
      and doc_id not like 'seed_%'
)

select
    'wikipedia'::text  as allikas,
    doc_id,
    pealkiri,
    tekst,
    'artikkel'::text   as dok_tyyp,
    coalesce(loomise_kuupaev, avaldatud) as avaldatud,
    allikas_url,
    laetud_kell,
    run_id
from viimased
where rn = 1
