# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS voebem.silver

# COMMAND ----------

display(spark.sql("""
                SELECT
                  count(*) AS LINHAS,
                  SUM(CASE WHEN partida_real is NULL THEN 1 ELSE 0 END) as partida_real_null_true,
                  SUM(CASE WHEN partida_real = 'null' then 1 else 0 END) as partida_real_null,
                  SUM(CASE WHEN partida_prevista = 'null' then 1 else 0 END) as partida_prevista_null,
                  SUM(CASE WHEN partida_prevista LIKE '%.%' THEN 1 ELSE 0 END) as fracao_sec
                FROM voebem.bronze.vra  
                  """))

# COMMAND ----------

spark.sql("""
          CREATE OR REPLACE TABLE voebem.silver.vra AS
          WITH TIPADO AS(
              SELECT
              icao_empresa,
              numero_voo,
              codigo_autorizacao,
              codigo_tipo_linha,
              icao_aero_origem,
              icao_aero_destino,
              try_cast(nullif(partida_prevista, 'null') AS TIMESTAMP ) AS partida_prevista,
              try_cast(nullif(partida_real, 'null') AS TIMESTAMP ) AS partida_real,
              try_cast(nullif(chegada_prevista, 'null') AS TIMESTAMP ) AS chegada_prevista,
              try_cast(nullif(chegada_real, 'null') AS TIMESTAMP ) AS chegada_real,
              situacao_voo,
              nullif(codigo_justificativa, 'N/A') AS codigo_justificativa,
              _arquivo_origem,
              _ingerido_em
            FROM voebem.bronze.vra
          )
          SELECT
              icao_empresa,
              numero_voo,
              codigo_autorizacao,
              codigo_tipo_linha,
              icao_aero_origem,
              icao_aero_destino,
              partida_prevista,
              CAST (partida_prevista AS DATE) AS partida_prevista_data,
              date_format(partida_prevista, 'HH:mm') AS partida_prevista_hora,
              
              partida_real,
              CAST (partida_real AS DATE) AS partida_real_data,
              date_format(partida_real, 'HH:mm') AS partida_real_hora,

              chegada_prevista,
              CAST (chegada_prevista AS DATE) AS chegada_prevista_data,
              date_format(chegada_prevista, 'HH:mm') AS chegada_prevista_hora,

              chegada_real,
              CAST (chegada_real AS DATE) AS chegada_real_data,
              date_format(chegada_real, 'HH:mm') AS chegada_real_hora,      

              CAST(timestampdiff(MINUTE, partida_prevista, partida_real) AS INT) AS atraso_partida_min,
              CAST(timestampdiff(MINUTE, chegada_prevista, chegada_real) AS INT) AS atraso_chegada_min,
              CAST(timestampdiff(MINUTE, partida_prevista, partida_real)
              - timestampdiff(MINUTE, chegada_prevista, chegada_real) AS INT) AS minutos_recuperados,  

              situacao_voo,
              codigo_justificativa,
              _arquivo_origem,
              _ingerido_em,
              current_timestamp() AS _transformado_em
            FROM TIPADO
          
          """)
print("silver.vra criada")

# COMMAND ----------

display(spark.sql("""
                  SELECT
                    (SELECT COUNT(*) FROM voebem.bronze.vra) AS bronze_vra,
                    (SELECT COUNT(*) FROM voebem.silver.vra) AS silver_vra,
                    (SELECT COUNT(*) FROM voebem.bronze.vra) - (SELECT COUNT(*) FROM voebem.silver.vra) AS diferenca
                  
                  """))

# COMMAND ----------

display(spark.sql("""
                  SELECT * FROM voebem.silver.vra
                  ORDER BY partida_prevista
                  LIMIT 5
                  """))

# COMMAND ----------

spark.sql("""
          CREATE OR REPLACE TABLE voebem.silver.empresas AS
          SELECT
            icao,
            sigla_iata,
            razao_social,
            servico,
            cidade,
            uf,
            situacao,
            'nacional' AS origem_cadastro,
            _arquivo_origem,
            _ingerido_em,
            current_timestamp() as _transformado_em
          FROM voebem.bronze.empresas_nacionais
          UNION ALL
          SELECT
            icao,
            sigla_iata,
            razao_social,
            servico,
            cidade,
            uf,
            situacao,
            'estrangeira' AS origem_cadastro,
            _arquivo_origem,
            _ingerido_em,
            current_timestamp() as _transformado_em 
          FROM voebem.bronze.empresas_estrangeiras         
          """)
          
display(spark.sql("""
                  SELECT
                  (SELECT COUNT(*) FROM voebem.bronze.empresas_nacionais) AS bronze_nacionais,
                  (SELECT COUNT(*) FROM voebem.bronze.empresas_estrangeiras) AS bronze_estrangeiras,
                  (SELECT COUNT(*) FROM voebem.silver.empresas) AS silver_empresas,
                  (SELECT COUNT(*) FROM voebem.bronze.empresas_nacionais) + (SELECT COUNT(*) FROM voebem.bronze.empresas_estrangeiras) AS soma_esperada
                  """))

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE TABLE voebem.silver.aerodromos AS
SELECT
    icao,
    ciad,
    nome, 
    municipio,
    uf AS uf_nome,
    municipio_servido,
    uf_servido as uf_servido_nome,
    latitude as latitude_dms,
    longitude as longitude_dms,
    try_cast(replace(altitude, ',', '.') AS DOUBLE) as altitude_m,
    situacao,
    _ingerido_em,
    current_timestamp() as _transformado_em
FROM voebem.bronze.aerodramos               
          """)


spark.sql("""
CREATE OR REPLACE TABLE voebem.silver.codigos_operacoes AS
SELECT
    dominio,
    codigo,
    descricao,
    current_timestamp() as _transformado_em
FROM voebem.bronze.codigos_operacao    
    """)
