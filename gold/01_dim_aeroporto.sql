CREATE OR REPLACE TABLE voebem.gold.dim_aeroporto AS
WITH aeroporto_do_fato AS(
    SELECT DISTINCT icao_aero_origem AS icao FROM voebem.silver.vra WHERE
    icao_aero_origem IS NOT NULL AND icao_aero_origem <> ''
    UNION
    SELECT DISTINCT icao_aero_destino AS icao FROM voebem.silver.vra WHERE
    icao_aero_destino IS NOT NULL AND icao_aero_destino <> ''    
),
cadastro AS(
    SELECT icao, nome, municipio, uf_nome, municipio_servido, uf_servido_nome
    FROM(
        SELECT *, ROW_NUMBER() OVER (PARTITION BY icao ORDER BY nome) AS rn
        FROM voebem.silver.aerodromos
        WHERE icao IS NOT NULL AND icao <> ''
    )
    WHERE rn = 1
)
SELECT
    a.icao AS icao_aeroporto,
    COALESCE(c.nome, concat('AEROPORTO FORA DO CADASTRO ANAC (' , a.icao, ')' )) AS nome_aeroporto,
    c.municipio AS municipio_aeroporto,
    c.uf_nome AS uf_nome,
    CASE WHEN a.icao RLIKE '^S[BDIJNSW]' THEN 'Brasil' ELSE 'Exterior' END AS pais_aeroporto,
    (c.icao IS NOT NULL) AS no_cadastro_anac,
    current_timestamp() AS _processado_em
FROM aeroporto_do_fato a
LEFT JOIN cadastro c ON a.icao = c.icao
