# VoeBem

Projeto de dados no Databricks sobre voos regulares no Brasil, a partir dos dados de voos (VRA) e dos cadastros de aeródromos e empresas da ANAC. As tabelas ficam no catálogo `voebem`, em arquitetura medalhão (bronze, silver e gold).

## Estrutura

```
.
├── setup/
│   └── 00_setup.sql                      # schemas e volume (rodar uma vez)
├── bronze/
│   └── 01_ingestao_bronze.py             # notebook: CSVs do volume -> tabelas bronze
├── silver/
│   └── 01_transformacao_silver.py        # notebook: tipagem e padronização
├── pipelines/
│   └── voebem_qualidade_silver/
│       └── transformations/              # pipeline declarativo (Lakeflow) de qualidade
│           ├── 01_vra_marcado.sql
│           ├── 02_vra_auditado.sql
│           └── 03_vra_quarentena.sql
├── gold/                                 # camada gold, em ordem de execução
│   ├── 00_schema.sql
│   ├── 01_dim_aeroporto.sql
│   ├── 02_fato_voos.sql
│   ├── 03_obt_voos.sql
│   ├── 04_comentarios_colunas.py         # notebook: comentários de coluna no Unity Catalog
│   └── 05_verificacoes.py                # notebook: cobertura de comentários, tags e linhagem
├── docs/
│   └── estudo_qualidade_silver.ipynb     # estudo exploratório de qualidade (histórico)
└── README.md
```

Os arquivos `.py` estão no formato de notebook do Databricks (`# Databricks notebook source`), então podem ser usados via Git folder ou importados no workspace.

## Fluxo de dados

| Camada | Tabelas | Origem |
|---|---|---|
| arquivos | CSVs no volume `voebem.bronze.arquivos` | Upload manual a partir do site da ANAC |
| bronze | `bronze.vra`, `aerodramos`, `empresas_nacionais`, `empresas_estrangeiras`, `codigos_operacao` | `bronze/01_ingestao_bronze.py` |
| silver | `silver.vra`, `aerodromos`, `empresas`, `codigos_operacoes` | `silver/01_transformacao_silver.py` |
| qualidade da silver | `vra_auditado` (view com expectations), `vra_quarentena` (materialized view) | `pipelines/` |
| gold | `gold.dim_aeroporto`, `fato_voos`, `obt_voos` | `gold/` |

A gold lê `silver.vra`, `aerodromos`, `empresas` e `codigos_operacoes` diretamente. O pipeline de qualidade mede a silver e não alimenta a gold.

Bronze, silver e gold recriam as tabelas por completo a cada execução (`overwrite` ou `CREATE OR REPLACE`). No pipeline de qualidade, `vra_auditado` é uma view e `vra_quarentena` é uma materialized view, atualizada a cada execução do pipeline. Não há carga incremental.

## Dados de entrada

Os CSVs são baixados do site da ANAC e enviados manualmente para o volume, com esta organização (os nomes vêm do código da bronze):

```
/Volumes/voebem/bronze/arquivos/
├── vra/
│   └── *.csv                                  # voos, separador ";", UTF-8
└── referencas/
    ├── AerodromosPublicos.csv                 # ISO-8859-1
    ├── pda_empresas_aereas_nacionais.csv
    └── pda_empresas_aereas_estrangeiros.csv
```

Os CSVs não são versionados (`.gitignore`). A tabela `codigos_operacao` não vem de arquivo: as descrições dos códigos de autorização (DI) e de tipo de linha estão escritas direto no notebook da bronze.

## Como executar

A orquestração é manual. Ordem sugerida:

1. `setup/00_setup.sql`, uma vez. O catálogo `voebem` precisa existir antes.
2. Enviar os CSVs para o volume.
3. `bronze/01_ingestao_bronze.py`
4. `silver/01_transformacao_silver.py`
5. Pipeline de qualidade: criar no workspace apontando para `pipelines/voebem_qualidade_silver/transformations/` e executar. Ele só depende da silver e pode rodar em paralelo à gold.
6. Gold: `00` → `01` → `02` → `03` → `04` → `05`.

Rode o `04` depois do `03`, porque `CREATE OR REPLACE TABLE` recria a tabela e os comentários de coluna precisam ser aplicados de novo. O `05` usa `system.access.table_lineage`, que exige acesso às system tables.

## Decisões de projeto

- **A silver não perde registros.** As nove expectations do pipeline de qualidade estão em modo *warn*: medem e publicam métricas no event log, sem descartar linhas. A quarentena é um espelho de diagnóstico, não um filtro.
- **Classificação de negócio fica na gold.** A silver só guarda fatos verificáveis. Escopo (doméstico ou internacional), pontualidade e exclusões são decididos na gold.
- **`obt_voos` é desenhada para uma IA consumir.** Uma linha por etapa de voo, sem joins para quem consulta, e toda coluna de código tem a de descrição ao lado.
- **Atrasos fora da faixa são anulados, não removidos.** Quando o atraso de partida ou de chegada está fora de -120 a 1440 minutos, as três métricas de atraso (`atraso_partida_min`, `atraso_chegada_min`, `minutos_recuperados`) e os flags de pontualidade ficam nulos, e a linha é marcada em `atraso_fora_de_faixa`.

## Pendências conhecidas

Itens conhecidos que continuam em aberto.

**Gold**
1. A faixa de atraso (-120 a 1440) e o critério de 15 minutos aparecem em mais de um arquivo (pipeline de qualidade e gold). Vale centralizar para evitar divergência.

**Bronze**
2. Os nomes `aerodramos` (tabela) e `referencas` (pasta) têm erro de digitação, mas são os nomes reais no workspace. Foram mantidos; renomear exige mudar o ambiente junto com o código.

**Estudo de qualidade (`docs/`)** — tratar como histórico, não como referência de implementação
3. A última célula (validações de negócio) não tem saída salva, então seus resultados não foram registrados.
4. Só a ausência de duplicatas em `aerodromos` foi verificada no estudo. Nas demais tabelas a duplicidade não foi medida, e a gold deduplica a `vra` por `ROW_NUMBER`.
5. Parte das recomendações diverge do que o pipeline e a gold fazem (inserir empresas e aeródromos faltantes na silver, em vez de medir com *warn* e usar texto de fallback). As tabelas `gold.vra_analise` e `gold.vra_quality_metrics` citadas no SQL de exemplo são propostas e não existem no projeto.

**Fora do repositório**
6. A configuração do pipeline de qualidade (schema de destino, por exemplo) não está versionada.
