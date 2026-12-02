CREATE OR REPLACE TABLE voebem.gold.fato_voos AS
WITH vra_sem_duplicata AS(
    SELECT * FROM (
        SELECT *,
        ROW_NUMBER() OVER(
            PARTITION BY icao_empresa, numero_voo, codigo_autorizacao, codigo_tipo_linha, icao_aero_origem, icao_aero_destino, partida_prevista, partida_real, chegada_prevista, chegada_real, situacao_voo
            ORDER BY _ingerido_em 
        ) AS _rn
        FROM voebem.silver.vra
    ) WHERE _rn=1
),

empresa AS (
    SELECT icao, razao_social, origem_cadastro
    FROM(
        SELECT *, ROW_NUMBER() OVER(
            PARTITION BY icao
            ORDER BY CASE WHEN situacao = 'ATIVA' THEN 0 ELSE 1 END, razao_social
        ) AS _rn
        FROM voebem.silver.empresas
        WHERE icao IS NOT NULL AND icao <> ''
    )
    WHERE _rn=1
),

di AS (
SELECT
    codigo, descricao FROM voebem.silver.codigos_operacoes WHERE
    dominio = 'codigo_di'
),

tipo_linha AS (
SELECT
    codigo, descricao FROM voebem.silver.codigos_operacoes WHERE
    dominio = 'codigo_tipo_linha'
),

base AS(
    SELECT v.*,
    (v.atraso_partida_min IS NOT NULL AND (v.atraso_partida_min < -120 OR v.atraso_partida_min > 1440))
    OR (v.atraso_chegada_min IS NOT NULL AND (v.atraso_chegada_min < -120 OR v.atraso_chegada_min > 1440))
    AS atraso_fora_de_faixa
    FROM vra_sem_duplicata v
)
SELECT
    b.icao_empresa,
    COALESCE(e.razao_social, concat('COMPANHIA NÃO CADASTRADA (', b.icao_empresa, ')')) AS nome_companhia,
    e.origem_cadastro AS origem_cadastro,
    b.numero_voo,

    b.codigo_autorizacao,
    COALESCE(d.descricao, concat('CODIGO NÃO CADASTRADO (', b.codigo_autorizacao, ')')) AS descricao_di,
    b.codigo_tipo_linha,
    COALESCE(t.descricao, concat('CODIGO NÃO CADASTRADO (', b.codigo_tipo_linha, ')')) AS descricao_tipo_linha,

    --REGRA DE NEGOCIO: ESCOPO DO VOO
    CASE
        WHEN b.codigo_tipo_linha IN ('N', 'C') THEN 'Domestico'
        WHEN b.codigo_tipo_linha IN ('I', 'G') THEN 'Internacional'
        ELSE 'Não classificado'
    END AS escopo_voo,

    --chaves de dimensão para dim_aeroporto
    b.icao_aero_origem,
    b.icao_aero_destino,
    concat(b.icao_aero_origem, '-' , b.icao_aero_destino ) AS rota,
    
    b.partida_prevista,
    b.partida_prevista_data,
    b.partida_prevista_hora,
    hour(b.partida_prevista) AS hora_partida_prevista,
    CASE dayofweek(b.partida_prevista_data)
        WHEN 1 THEN 'domingo'
        WHEN 2 THEN 'segunda'
        WHEN 3 THEN 'terça'
        WHEN 4 THEN 'quarta'
        WHEN 5 THEN 'quinta'
        WHEN 6 THEN 'sexta'
        WHEN 7 THEN 'sábado'
    END AS dia_semana,
    date_trunc('MONTH', b.partida_prevista_data) AS mes_ref,
    b.partida_real,
    b.chegada_prevista,
    b.chegada_real,

    -- atraso fora da faixa (-120 a 1440 min): as tres metricas ficam nulas, a linha continua
    CASE WHEN b.atraso_fora_de_faixa THEN NULL ELSE b.atraso_partida_min END AS atraso_partida_min,
    CASE WHEN b.atraso_fora_de_faixa THEN NULL ELSE b.atraso_chegada_min END AS atraso_chegada_min,
    CASE WHEN b.atraso_fora_de_faixa THEN NULL ELSE b.minutos_recuperados END AS minutos_recuperados,
    b.atraso_fora_de_faixa,

    CASE WHEN b.atraso_fora_de_faixa OR b.atraso_partida_min IS NULL THEN NULL ELSE b.atraso_partida_min <= 15 END AS partida_pontual,

    CASE WHEN b.atraso_fora_de_faixa OR b.atraso_chegada_min IS NULL THEN NULL ELSE b.atraso_chegada_min <= 15 END AS chegada_pontual,

    b.situacao_voo,
    (b.situacao_voo = 'CANCELADO') AS voo_cancelado,
    (b.situacao_voo = 'REALIZADO') AS voo_realizado,

    current_timestamp() AS _processado_em
FROM base b
LEFT JOIN empresa e ON b.icao_empresa = e.icao
LEFT JOIN di d ON b.codigo_autorizacao = d.codigo
LEFT JOIN tipo_linha t ON b.codigo_tipo_linha = t.codigo
