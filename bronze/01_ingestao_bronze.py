# Databricks notebook source
from pyspark.sql import functions as F
CAMINHO = "/Volumes/voebem/bronze/arquivos/vra/*.csv"
TABELA = "voebem.bronze.vra"

# COMMAND ----------

bruto = (
    spark.read.format("csv")
    .option("sep", ";")
    .option("header", True)
    .option("skipRows", 1)
    .option("quote", '"')
    .option("escape", '"')
    .option("encoding", "UTF-8")
    .option("mode", "permissive")
    .load(CAMINHO)
)
print("colunas lidas no arquivo:")
for c in bruto.columns:
    print(f" {c!r} ")

# COMMAND ----------

RENOMEAR = {
    'ICAO Empresa Aérea': "icao_empresa",
    'Número Voo': "numero_voo",
    'Código Autorização (DI)': "codigo_autorizacao",
    'Código Tipo Linha': "codigo_tipo_linha",
    'ICAO Aeródromo Origem': "icao_aero_origem",
    'ICAO Aeródromo Destino': "icao_aero_destino",
    'Partida Prevista': "partida_prevista",
    'Partida Real': "partida_real",
    'Chegada Prevista': "chegada_prevista",
    'Chegada Real': "chegada_real",
    'Situação Voo': "situacao_voo",
    'Código Justificativa': "codigo_justificativa"
}

renomeado = bruto.select(
    *[ F.col(f"{origem}").cast("string").alias(destino) for origem, destino in RENOMEAR.items()]
)

# COMMAND ----------

bronze = renomeado.withColumn(
    "_arquivo_origem", F.col("_metadata.file_name")
    ).withColumn(
        "_ingerido_em", F.current_timestamp()
    )

# COMMAND ----------

(bronze.write.format("delta")
.mode("overwrite")
.option("overwriteSchema", "true")
.saveAsTable(TABELA)
)

print(f"{TABELA}: {spark.table(TABELA).count() :,} linhas")

# COMMAND ----------

display(
    spark.sql(f"""
              SELECT _arquivo_origem, count(*) AS linhas, MAX(_ingerido_em) AS _ingerido_em
              FROM {TABELA}
              GROUP BY _arquivo_origem
              ORDER BY _arquivo_origem
              """)
)

# COMMAND ----------

REF = "/Volumes/voebem/bronze/arquivos/referencas"
SEM_ASPAS = chr(0)

# COMMAND ----------

aerodramos_bruto = (
    spark.read.format("csv")
    .option("sep", ";")
    .option("header", True)
    .option("skipRows", 1)
    .option("quote", SEM_ASPAS)
    .option("encoding", "ISO-8859-1")
    .option("mode", "permissive")
    .load("/Volumes/voebem/bronze/arquivos/referencas/AerodromosPublicos.csv")
)

# Nomes das colunas na ordem do arquivo
aerodramos = aerodramos_bruto.toDF(
    "icao",
    "ciad",
    "nome",
    "municipio",
    "uf",
    "municipio_servido",
    "uf_servido",
    "lat_geopoint",
    "long_geopoint",
    "latitude",
    "longitude",
    "altitude",
    "operacao_diurna",
    "operacao_noturna",
    "situacao",
    "validade_registro",
    "portaria_registro",
    "link_portaria"
).withColumn("_ingerido_em", F.current_timestamp())

aerodramos.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("voebem.bronze.aerodramos")
display(spark.sql(f"""
                  SELECT icao, nome, municipio, uf FROM voebem.bronze.aerodramos
                  WHERE icao IN ('SBRB', 'SBGR', 'SBSP', "SBFZ")
                  """))

# COMMAND ----------

def ler_empresas(arquivo:str):
    return(
        spark.read.format("csv")
        .option("sep", ";")
        .option("header", True)
        .option("skipRows", 1)
        .option("quote", '"')
        .option("encoding", "UTF-8")
        .load(f"{REF}/{arquivo}")
        .select(
            F.col("ICAO").alias("icao"),
            F.col("Estrangeira").alias("sigla_iata"),
            F.col("Razao").alias("razao_social"),
            F.col("Servico").alias("servico"),
            F.col("Cidade").alias("cidade"),
            F.col("UF").alias("uf"),
            F.col("Ativa").alias("situacao"),
        )
        .withColumn("_arquivo_origem", F.lit(arquivo))
        .withColumn("_ingerido_em", F.current_timestamp())
    )

for arquivo, tabela in [
    ("pda_empresas_aereas_nacionais.csv",    "voebem.bronze.empresas_nacionais"),
    ("pda_empresas_aereas_estrangeiros.csv", "voebem.bronze.empresas_estrangeiras"),
]:
    ler_empresas(arquivo).write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(tabela)
    print(f"{tabela}: {spark.table(tabela).count():,} linhas")

# COMMAND ----------

CODIGOS = [
    ("codigo_di", "0", "Etapa Regular"),
    ("codigo_di", "2", "Etapa Extra"),
    ("codigo_di", "3", "Etapa de Retorno"),
    ("codigo_di", "4", "Inclusão de Etapa"),
    ("codigo_di", "6", "Etapa Não Remunerada Sem Transporte de Objetos"),
    ("codigo_di", "7", "Etapa de Voo de Fretamento"),
    ("codigo_di", "9", "Etapa de Voo Charter"),
    ("codigo_di", "D", "Etapa de Voo Duplicada"),
    ("codigo_di", "E", "Etapa Não Remunerada Com Transporte de Objetos"),
    ("codigo_tipo_linha", "N", "Doméstica Mista"),
    ("codigo_tipo_linha", "C", "Doméstica Cargueira"),
    ("codigo_tipo_linha", "I", "Internacional Mista"),
    ("codigo_tipo_linha", "G", "Internacional Cargueira"),
]

codigos = spark.createDataFrame(CODIGOS, "dominio string, codigo string, descricao string")
codigos.write.format("delta").mode("overwrite").option(
    "overwriteSchema", "true"
).saveAsTable("voebem.bronze.codigos_operacao")

print(f"bronze.codigos_operacao: {spark.table('voebem.bronze.codigos_operacao').count()} linhas")
display(spark.table("voebem.bronze.codigos_operacao"))

# COMMAND ----------

# Consulta 1: Quantos registros existem na tabela?
count_query = spark.sql("""
    SELECT COUNT(*) as total_registros
    FROM voebem.bronze.vra
""")

print("1. Total de registros na tabela:")
display(count_query)

# Consulta 2: Quais são as colunas disponíveis e seus tipos?
schema_query = spark.sql("""
    DESCRIBE voebem.bronze.vra
""")
print("\n")
print("2. Colunas e seus tipos:")
display(schema_query)

# Consulta 3: Quais são os primeiros 10 registros?
first_10_query = spark.sql("""
    SELECT *
    FROM voebem.bronze.vra
    LIMIT 10
""")
print("\n")
print("3. Primeiros 10 registros:")
display(first_10_query)
