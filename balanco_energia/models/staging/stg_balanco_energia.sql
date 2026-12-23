WITH source AS(
    SELECT *
    FROM {{source('balanco', 'raw_data_balanco_energia')}}
),
cleaned AS (
    SELECT 
        id_subsistema,
        nom_subsistema AS regiao,
        din_instante AS data_hora,
        val_gerhidraulica,
        val_gertermica,
        val_gereolica,
        val_gersolar,
        val_carga
    FROM source
)
SELECT * FROM cleaned