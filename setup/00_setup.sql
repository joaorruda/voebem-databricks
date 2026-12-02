-- ---------------------------------------------------------------------------
-- Preparacao do ambiente. Rode uma vez, antes da bronze.
--
-- Pre-requisito: o catalogo `voebem` ja existe no workspace.
-- ---------------------------------------------------------------------------

CREATE SCHEMA IF NOT EXISTS voebem.bronze;
CREATE SCHEMA IF NOT EXISTS voebem.silver;
CREATE SCHEMA IF NOT EXISTS voebem.gold;

-- Volume que recebe os CSVs da ANAC (upload manual, veja o README)
CREATE VOLUME IF NOT EXISTS voebem.bronze.arquivos;
