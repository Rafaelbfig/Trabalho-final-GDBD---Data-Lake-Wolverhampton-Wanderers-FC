-- ============================================================
-- Trabalho final GDBD - Data Lake do meu clube
-- Aluno: Rafael Barbosa Figueiroa (2025439)
-- Clube: Wolverhampton Wanderers FC (Premier League 2024/25)
-- Bucket: s3://trabalhofinal-rafaelbfigueiroa/   Regiao: us-east-1
-- Ferramenta usada nas camadas Clean e Curated: CTAS no Athena
-- ============================================================


-- ------------------------------------------------------------
-- 0. DATABASE
-- ------------------------------------------------------------
CREATE DATABASE gdbd_trabalho;


-- ------------------------------------------------------------
-- 1. RAW (CSV, 380 jogos, tudo como string)
-- O CSV foi gerado a partir de premier-league/2024-25/en.1.json.
-- 16 jogos nao tem placar do intervalo (ht1/ht2 vazios).
-- ------------------------------------------------------------
CREATE EXTERNAL TABLE gdbd_trabalho.jogos_raw (
  round string,
  date  string,
  time  string,
  team1 string,
  team2 string,
  ht1   string,
  ht2   string,
  ft1   string,
  ft2   string
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 's3://trabalhofinal-rafaelbfigueiroa/raw/jogos_raw/'
TBLPROPERTIES ('skip.header.line.count'='1');

-- Conferencia da Raw (esperado: 380)
SELECT COUNT(*) FROM gdbd_trabalho.jogos_raw;


-- ------------------------------------------------------------
-- 2. CLEAN (Parquet, tipos corretos, sem jogos sem placar,
--    colunas padronizadas). Placar do intervalo descartado.
-- ------------------------------------------------------------
CREATE TABLE gdbd_trabalho.jogos_clean
WITH (
  format = 'PARQUET',
  write_compression = 'SNAPPY',
  external_location = 's3://trabalhofinal-rafaelbfigueiroa/clean/jogos_clean/'
) AS
SELECT
  CAST(regexp_extract(round, '\d+') AS integer) AS rodada,
  CAST("date" AS date)                          AS data,
  "time"                                        AS hora,
  team1                                         AS mandante,
  team2                                         AS visitante,
  CAST(ft1 AS integer)                          AS gols_mandante,
  CAST(ft2 AS integer)                          AS gols_visitante
FROM gdbd_trabalho.jogos_raw
WHERE ft1 <> '' AND ft2 <> '';

-- Conferencia da Clean (esperado: 380, ago/2024 a mai/2025)
SELECT COUNT(*), MIN(data), MAX(data) FROM gdbd_trabalho.jogos_clean;


-- ------------------------------------------------------------
-- 3. CURATED (Parquet particionado por year/month, uma linha
--    por jogo do Wolves, na otica do clube)
-- As colunas de particao sao as ultimas do SELECT.
-- ------------------------------------------------------------
CREATE TABLE gdbd_trabalho.jogos_curated
WITH (
  format = 'PARQUET',
  write_compression = 'SNAPPY',
  external_location = 's3://trabalhofinal-rafaelbfigueiroa/curated/jogos_curated/',
  partitioned_by = ARRAY['year', 'month']
) AS
SELECT
  data,
  adversario,
  casa,
  gols_pro,
  gols_contra,
  CASE
    WHEN gols_pro > gols_contra THEN 3
    WHEN gols_pro = gols_contra THEN 1
    ELSE 0
  END AS pontos,
  year(data)  AS year,
  month(data) AS month
FROM (
  -- jogos como mandante
  SELECT data, visitante AS adversario, true AS casa,
         gols_mandante AS gols_pro, gols_visitante AS gols_contra
  FROM gdbd_trabalho.jogos_clean
  WHERE mandante = 'Wolverhampton Wanderers FC'
  UNION ALL
  -- jogos como visitante (gols pro/contra invertidos)
  SELECT data, mandante AS adversario, false AS casa,
         gols_visitante AS gols_pro, gols_mandante AS gols_contra
  FROM gdbd_trabalho.jogos_clean
  WHERE visitante = 'Wolverhampton Wanderers FC'
);

-- Particoes (esperado: year=2024/month=8 ate year=2025/month=5)
SHOW PARTITIONS gdbd_trabalho.jogos_curated;

-- Conferencia da Curated (esperado: 38 jogos, 42 pontos, saldo -15)
-- Query ID: 667c03da-3910-459e-b664-c15d0f6d4ff2  (2118 bytes)
SELECT COUNT(*), SUM(pontos), SUM(gols_pro) - SUM(gols_contra) AS saldo
FROM gdbd_trabalho.jogos_curated;


-- ------------------------------------------------------------
-- 4. MEDICAO: mesma pergunta nas duas tabelas
-- Pergunta: quantos pontos o Wolves fez em dezembro de 2024?
-- ------------------------------------------------------------

-- 4a. Na tabela CSV (raw): sem coluna de pontos e sem particao,
-- calcula os pontos na consulta e filtra a data como texto.
-- Query ID: 69534fb1-3640-4d62-b756-52a82513db0d
-- Data scanned: 27321 bytes | Resultado: 7
SELECT SUM(
  CASE
    WHEN team1 = 'Wolverhampton Wanderers FC' AND CAST(ft1 AS integer) > CAST(ft2 AS integer) THEN 3
    WHEN team2 = 'Wolverhampton Wanderers FC' AND CAST(ft2 AS integer) > CAST(ft1 AS integer) THEN 3
    WHEN CAST(ft1 AS integer) = CAST(ft2 AS integer) THEN 1
    ELSE 0
  END
) AS pontos
FROM gdbd_trabalho.jogos_raw
WHERE (team1 = 'Wolverhampton Wanderers FC' OR team2 = 'Wolverhampton Wanderers FC')
  AND "date" LIKE '2024-12-%';

-- 4b. Na tabela Parquet particionada (curated): le so a coluna
-- pontos e so a particao year=2024/month=12 (partition pruning).
-- Query ID: 56270524-1272-4ac0-bd47-da24bb8f5c3c
-- Data scanned: 74 bytes | Resultado: 7
SELECT SUM(pontos) AS pontos
FROM gdbd_trabalho.jogos_curated
WHERE year = 2024 AND month = 12;


-- ------------------------------------------------------------
-- 5. AS 8 PERGUNTAS (todas na tabela curated)
-- ------------------------------------------------------------

-- 5.1 jogos (resposta: 38)
SELECT COUNT(*) AS jogos FROM gdbd_trabalho.jogos_curated;

-- 5.2 pontos (resposta: 42)
SELECT SUM(pontos) AS pontos FROM gdbd_trabalho.jogos_curated;

-- 5.3 saldo_gols (resposta: -15)
SELECT SUM(gols_pro) - SUM(gols_contra) AS saldo_gols
FROM gdbd_trabalho.jogos_curated;

-- 5.4 pontos_casa (resposta: 21)
SELECT SUM(pontos) AS pontos_casa
FROM gdbd_trabalho.jogos_curated
WHERE casa = true;

-- 5.5 pontos_fora (resposta: 21)
SELECT SUM(pontos) AS pontos_fora
FROM gdbd_trabalho.jogos_curated
WHERE casa = false;

-- 5.6 maior_vitoria_saldo (resposta: 3; 0 se nunca venceu)
SELECT COALESCE(MAX(gols_pro - gols_contra), 0) AS maior_vitoria_saldo
FROM gdbd_trabalho.jogos_curated
WHERE gols_pro > gols_contra;

-- 5.7 melhor_mes (resposta: 2025-04, com 15 pontos)
-- Empate no total de pontos: fica o mes mais antigo.
SELECT format('%d-%02d', year, month) AS melhor_mes, SUM(pontos) AS pts
FROM gdbd_trabalho.jogos_curated
GROUP BY year, month
ORDER BY pts DESC, year ASC, month ASC
LIMIT 1;

-- 5.8 maior_sequencia_invicta (resposta: 7)
-- Jogos seguidos sem perder (pontos > 0), na ordem das datas.
-- Tecnica de "ilhas" com funcoes de janela (OVER): jogos
-- consecutivos sem perder tem a mesma diferenca entre o numero
-- do jogo (rn) e a posicao dentro dos jogos sem derrota.
WITH ord AS (
  SELECT pontos, ROW_NUMBER() OVER (ORDER BY data) AS rn
  FROM gdbd_trabalho.jogos_curated
),
nl AS (
  SELECT rn - ROW_NUMBER() OVER (ORDER BY rn) AS grp
  FROM ord
  WHERE pontos > 0
)
SELECT COALESCE(MAX(c), 0) AS maior_sequencia_invicta
FROM (SELECT grp, COUNT(*) AS c FROM nl GROUP BY grp);
