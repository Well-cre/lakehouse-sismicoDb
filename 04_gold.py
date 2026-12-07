# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04_gold · da Silver para a primeira resposta
# MAGIC
# MAGIC **Lakehouse Sísmico · aula 3 de 4**
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Entra** | `sismos.silver.eventos` · as duas fontes |
# MAGIC | **Sai** | `sismos.gold.terremotos_por_mes` · 1 linha por mês **e por fonte** |
# MAGIC | **Filtro** | só `tipo = 'earthquake'`: aqui a pergunta é sobre terremoto |
# MAGIC | **Regra** | `CREATE OR REPLACE`: a Gold é recalculada inteira a cada execução |
# MAGIC
# MAGIC A pergunta da resseguradora: **onde o chão treme, com que força, com que frequência, e quanto a primeira
# MAGIC estimativa erra.** Em aula sai a frequência. **Com que força** e **onde** são o desafio 3, num notebook só de SQL.
# MAGIC A quarta precisa do Change Data Feed acumulando revisões, e fica para a aula 4.
# MAGIC
# MAGIC Por que recalcular inteira, se na Bronze e na Silver a gente fez de tudo para não reprocessar? Porque a Gold é
# MAGIC **pequena** (dezenas de linhas) e **derivada**: tudo o que ela tem dá para refazer a partir da Silver. Na
# MAGIC Bronze, o `overwrite` jogaria fora o histórico. Aqui, não há o que perder. E o Delta guarda as versões anteriores
# MAGIC mesmo assim.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS sismos;
# MAGIC CREATE SCHEMA  IF NOT EXISTS sismos.gold;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Com que frequência: terremotos por mês e por fonte
# MAGIC A `fonte` entra no `GROUP BY` e vira coluna da Gold. Somar USGS com EMSC daria um número sem sentido: o mesmo
# MAGIC terremoto grande está nos dois catálogos e seria contado duas vezes. A Gold mostra as duas visões lado a lado,
# MAGIC e quem lê escolhe.
# MAGIC
# MAGIC `count_if` conta as linhas em que a condição é verdadeira: dá várias contagens numa passada só.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE sismos.gold.terremotos_por_mes
# MAGIC COMMENT 'Terremotos de magnitude >= 2,5 por mês (UTC) e por fonte. Não some as fontes: o mesmo evento está nas duas. Origem: sismos.silver.eventos, tipo = earthquake'
# MAGIC AS
# MAGIC SELECT CAST(date_trunc('MONTH', evento_em) AS DATE) AS mes,
# MAGIC        fonte,
# MAGIC        count(*)                                    AS terremotos,
# MAGIC        round(avg(magnitude), 2)                    AS magnitude_media,
# MAGIC        max(magnitude)                              AS magnitude_max,
# MAGIC        count_if(magnitude >= 5)                    AS m5_ou_mais
# MAGIC FROM sismos.silver.eventos
# MAGIC WHERE tipo = 'earthquake'
# MAGIC GROUP BY ALL
# MAGIC ORDER BY mes, fonte;
# MAGIC
# MAGIC SELECT * FROM sismos.gold.terremotos_por_mes ORDER BY mes, fonte;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · As duas fontes lado a lado
# MAGIC A Gold tem uma linha por mês e fonte, o formato certo para guardar. Para **ler**, um analista quer as fontes em
# MAGIC colunas. `FILTER (WHERE ...)` faz isso sem `PIVOT`: cada agregação olha só as linhas da sua fonte.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT mes,
# MAGIC        sum(terremotos) FILTER (WHERE fonte = 'usgs') AS usgs,
# MAGIC        sum(terremotos) FILTER (WHERE fonte = 'emsc') AS emsc,
# MAGIC        sum(m5_ou_mais) FILTER (WHERE fonte = 'usgs') AS usgs_m5,
# MAGIC        sum(m5_ou_mais) FILTER (WHERE fonte = 'emsc') AS emsc_m5
# MAGIC FROM sismos.gold.terremotos_por_mes
# MAGIC GROUP BY mes
# MAGIC ORDER BY mes

# COMMAND ----------

# MAGIC %md
# MAGIC Duas leituras:
# MAGIC - **No total**, o EMSC vê quase o triplo. Ele agrega as redes regionais da Europa e do Mediterrâneo, que
# MAGIC   registram muito terremoto pequeno que o USGS não cataloga fora dos EUA.
# MAGIC - **Na magnitude 5 ou mais**, os dois ficam perto. Terremoto grande, a rede global inteira vê.
# MAGIC
# MAGIC Quem conta terremoto pequeno mede onde tem sismógrafo, e não onde o chão treme. É o **viés de detecção**, e o
# MAGIC desafio 3 vai medir isso grau a grau.
# MAGIC
# MAGIC Julho tem o maior número de magnitude 5 ou mais nas duas fontes: são as réplicas de Kamchatka. Uma média anual
# MAGIC esconderia isso.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Conferências
# MAGIC A Gold tem que somar, por fonte, o mesmo que a Silver filtrada. Se a consulta perder linha no caminho (um
# MAGIC `JOIN` errado, um filtro a mais), a soma denuncia.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT s.fonte,
# MAGIC        s.na_silver,
# MAGIC        g.na_gold,
# MAGIC        s.na_silver = g.na_gold AS bate
# MAGIC FROM (SELECT fonte, count(*) AS na_silver FROM sismos.silver.eventos
# MAGIC       WHERE tipo = 'earthquake' GROUP BY fonte) AS s
# MAGIC JOIN (SELECT fonte, sum(terremotos) AS na_gold FROM sismos.gold.terremotos_por_mes
# MAGIC       GROUP BY fonte) AS g
# MAGIC   ON s.fonte = g.fonte
# MAGIC ORDER BY s.fonte

# COMMAND ----------

# MAGIC %md
# MAGIC Rode o notebook de novo: a tabela é recriada e os números não mudam. `DESCRIBE HISTORY` mostra uma versão
# MAGIC `CREATE OR REPLACE TABLE AS SELECT` por execução.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY sismos.gold.terremotos_por_mes

# COMMAND ----------

# MAGIC %md
# MAGIC # Desafio 03 - Camada Gold
# MAGIC
# MAGIC Neste desafio foram criadas duas novas tabelas Gold a partir da tabela `sismos.silver.eventos`, considerando apenas registros com `tipo = 'earthquake'`.
# MAGIC
# MAGIC ## Tabela: terremotos_por_magnitude
# MAGIC
# MAGIC Objetivo: analisar a distribuição dos terremotos por magnitude e fonte.
# MAGIC
# MAGIC Informações geradas:
# MAGIC - Fonte (USGS ou EMSC)
# MAGIC - Grau inteiro da magnitude
# MAGIC - Quantidade de terremotos
# MAGIC - Percentual que cada grau representa dentro da própria fonte
# MAGIC
# MAGIC ## Tabela: terremotos_por_regiao
# MAGIC
# MAGIC Objetivo: analisar a ocorrência de terremotos por região e fonte.
# MAGIC
# MAGIC Informações geradas:
# MAGIC - Fonte (USGS ou EMSC)
# MAGIC - Região normalizada a partir do campo `lugar`
# MAGIC - Quantidade de terremotos
# MAGIC - Quantidade de terremotos com magnitude maior ou igual a 5
# MAGIC - Magnitude máxima registrada
# MAGIC - Profundidade média dos eventos
# MAGIC
# MAGIC ## Tratamento da região
# MAGIC
# MAGIC Como as fontes possuem formatos diferentes para o campo `lugar`, foi utilizada uma lógica específica para cada uma:
# MAGIC
# MAGIC - USGS: extração da região utilizando `CASE`, `SPLIT`, `ELEMENT_AT` e `REGEXP_REPLACE`.
# MAGIC - EMSC: utilização da região informada pela própria fonte com padronização de texto.
# MAGIC
# MAGIC ## Validação
# MAGIC
# MAGIC As tabelas Gold foram validadas comparando os totais por fonte com a tabela `sismos.silver.eventos`, garantindo consistência entre as camadas Silver e Gold.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE sismos.gold.terremotos_por_magnitude
# MAGIC COMMENT 'Distribuição de terremotos por magnitude inteira e fonte'
# MAGIC AS
# MAGIC
# MAGIC WITH base AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         fonte,
# MAGIC         CAST(FLOOR(magnitude) AS INT) AS magnitude_grau
# MAGIC     FROM sismos.silver.eventos
# MAGIC     WHERE tipo = 'earthquake'
# MAGIC
# MAGIC ),
# MAGIC
# MAGIC agregado AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         fonte,
# MAGIC         magnitude_grau,
# MAGIC         COUNT(*) AS quantidade
# MAGIC     FROM base
# MAGIC     GROUP BY
# MAGIC         fonte,
# MAGIC         magnitude_grau
# MAGIC
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     fonte,
# MAGIC     magnitude_grau,
# MAGIC     quantidade,
# MAGIC
# MAGIC     ROUND(
# MAGIC         quantidade * 100.0
# MAGIC         / SUM(quantidade)
# MAGIC             OVER (PARTITION BY fonte),
# MAGIC         2
# MAGIC     ) AS percentual_fonte
# MAGIC
# MAGIC FROM agregado;
# MAGIC SELECT * FROM sismos.gold.terremotos_por_magnitude ORDER BY magnitude_grau, fonte;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE sismos.gold.terremotos_por_regiao
# MAGIC COMMENT 'Indicadores de terremotos por região e fonte'
# MAGIC AS
# MAGIC
# MAGIC WITH base AS (
# MAGIC
# MAGIC     SELECT
# MAGIC
# MAGIC         fonte,
# MAGIC
# MAGIC         CASE
# MAGIC
# MAGIC             WHEN LOWER(fonte) = 'usgs' THEN
# MAGIC                 TRIM(
# MAGIC                     REGEXP_REPLACE(
# MAGIC                         ELEMENT_AT(
# MAGIC                             SPLIT(lugar, ','),
# MAGIC                             -1
# MAGIC                         ),
# MAGIC                         ' Earthquake',
# MAGIC                         ''
# MAGIC                     )
# MAGIC                 )
# MAGIC
# MAGIC             WHEN LOWER(fonte) = 'emsc' THEN
# MAGIC                 UPPER(TRIM(lugar))
# MAGIC
# MAGIC             ELSE lugar
# MAGIC
# MAGIC         END AS regiao,
# MAGIC
# MAGIC         magnitude,
# MAGIC         profundidade_km
# MAGIC
# MAGIC     FROM sismos.silver.eventos
# MAGIC     WHERE tipo = 'earthquake'
# MAGIC
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC
# MAGIC     fonte,
# MAGIC     regiao,
# MAGIC
# MAGIC     COUNT(*) AS quantidade_terremotos,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE
# MAGIC             WHEN magnitude >= 5 THEN 1
# MAGIC             ELSE 0
# MAGIC         END
# MAGIC     ) AS terremotos_mag5_ou_mais,
# MAGIC
# MAGIC     MAX(magnitude) AS magnitude_maxima,
# MAGIC
# MAGIC     ROUND(
# MAGIC         AVG(profundidade_km),
# MAGIC         2
# MAGIC     ) AS profundidade_media
# MAGIC
# MAGIC FROM base
# MAGIC GROUP BY
# MAGIC     fonte,
# MAGIC     regiao;
# MAGIC SELECT * FROM sismos.gold.terremotos_por_regiao ORDER BY regiao, fonte;

# COMMAND ----------

# MAGIC %sql SHOW COLUMNS IN sismos.silver.eventos

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM sismos.gold.terremotos_por_regiao
# MAGIC ORDER BY quantidade_terremotos DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM sismos.gold.terremotos_por_magnitude
# MAGIC ORDER BY fonte, magnitude_grau DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     fonte,
# MAGIC     ROUND(SUM(percentual_fonte), 2) AS percentual_total
# MAGIC FROM sismos.gold.terremotos_por_magnitude
# MAGIC GROUP BY fonte;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     magnitude_grau,
# MAGIC
# MAGIC     MAX(CASE WHEN fonte = 'usgs' THEN quantidade END) AS usgs,
# MAGIC     MAX(CASE WHEN fonte = 'emsc' THEN quantidade END) AS emsc,
# MAGIC
# MAGIC     MAX(CASE WHEN fonte = 'usgs' THEN percentual_fonte END) AS pct_usgs,
# MAGIC     MAX(CASE WHEN fonte = 'emsc' THEN percentual_fonte END) AS pct_emsc
# MAGIC
# MAGIC FROM sismos.gold.terremotos_por_magnitude
# MAGIC
# MAGIC GROUP BY magnitude_grau
# MAGIC
# MAGIC ORDER BY magnitude_grau;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     fonte,
# MAGIC     regiao,
# MAGIC     terremotos_mag5_ou_mais
# MAGIC FROM (
# MAGIC
# MAGIC     SELECT
# MAGIC         fonte,
# MAGIC         regiao,
# MAGIC         terremotos_mag5_ou_mais,
# MAGIC
# MAGIC         ROW_NUMBER() OVER (
# MAGIC             PARTITION BY fonte
# MAGIC             ORDER BY terremotos_mag5_ou_mais DESC
# MAGIC         ) AS rn
# MAGIC
# MAGIC     FROM sismos.gold.terremotos_por_regiao
# MAGIC
# MAGIC )
# MAGIC
# MAGIC WHERE rn <= 5
# MAGIC
# MAGIC ORDER BY fonte, terremotos_mag5_ou_mais DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH contagem AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         fonte,
# MAGIC         CAST(FLOOR(magnitude) AS INT) AS magnitude_grau,
# MAGIC         COUNT(*) AS quantidade
# MAGIC     FROM sismos.silver.eventos
# MAGIC     WHERE tipo = 'earthquake'
# MAGIC       AND fonte IN ('usgs','emsc')
# MAGIC     GROUP BY fonte, CAST(FLOOR(magnitude) AS INT)
# MAGIC
# MAGIC ),
# MAGIC
# MAGIC acumulado AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         fonte,
# MAGIC         magnitude_grau,
# MAGIC
# MAGIC         SUM(quantidade) OVER (
# MAGIC             PARTITION BY fonte
# MAGIC             ORDER BY magnitude_grau DESC
# MAGIC             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
# MAGIC         ) AS n_acumulado
# MAGIC
# MAGIC     FROM contagem
# MAGIC
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     magnitude_grau,
# MAGIC
# MAGIC     MAX(CASE
# MAGIC         WHEN fonte = 'usgs' THEN n_acumulado
# MAGIC     END) AS usgs_n_acumulado,
# MAGIC
# MAGIC     MAX(CASE
# MAGIC         WHEN fonte = 'emsc' THEN n_acumulado
# MAGIC     END) AS emsc_n_acumulado,
# MAGIC
# MAGIC     ROUND(
# MAGIC         LOG10(MAX(CASE
# MAGIC             WHEN fonte = 'usgs' THEN n_acumulado
# MAGIC         END)),
# MAGIC         4
# MAGIC     ) AS usgs_log10,
# MAGIC
# MAGIC     ROUND(
# MAGIC         LOG10(MAX(CASE
# MAGIC             WHEN fonte = 'emsc' THEN n_acumulado
# MAGIC         END)),
# MAGIC         4
# MAGIC     ) AS emsc_log10
# MAGIC
# MAGIC FROM acumulado
# MAGIC GROUP BY magnitude_grau
# MAGIC ORDER BY magnitude_grau;

# COMMAND ----------

# DBTITLE 1,Conferência geral (md)
# MAGIC %md
# MAGIC ## Conferência geral · as três Gold contra a Silver
# MAGIC Cada tabela Gold agregou a mesma base (`tipo = 'earthquake'`, por fonte). Se qualquer uma delas perdeu
# MAGIC linha no caminho, a soma discorda da Silver e o `bate` denuncia.

# COMMAND ----------

# DBTITLE 1,Conferência geral (sql)
# MAGIC %sql
# MAGIC SELECT s.fonte,
# MAGIC        s.na_silver,
# MAGIC        p.na_gold_por_mes,
# MAGIC        m.na_gold_por_magnitude,
# MAGIC        r.na_gold_por_regiao,
# MAGIC        s.na_silver = p.na_gold_por_mes
# MAGIC            AND s.na_silver = m.na_gold_por_magnitude
# MAGIC            AND s.na_silver = r.na_gold_por_regiao AS bate
# MAGIC FROM (SELECT fonte, count(*) AS na_silver
# MAGIC       FROM sismos.silver.eventos
# MAGIC       WHERE tipo = 'earthquake'
# MAGIC       GROUP BY fonte) AS s
# MAGIC JOIN (SELECT fonte, sum(terremotos) AS na_gold_por_mes
# MAGIC       FROM sismos.gold.terremotos_por_mes
# MAGIC       GROUP BY fonte) AS p
# MAGIC   ON p.fonte = s.fonte
# MAGIC JOIN (SELECT fonte, sum(quantidade) AS na_gold_por_magnitude
# MAGIC       FROM sismos.gold.terremotos_por_magnitude
# MAGIC       GROUP BY fonte) AS m
# MAGIC   ON m.fonte = s.fonte
# MAGIC JOIN (SELECT fonte, sum(quantidade_terremotos) AS na_gold_por_regiao
# MAGIC       FROM sismos.gold.terremotos_por_regiao
# MAGIC       GROUP BY fonte) AS r
# MAGIC   ON r.fonte = s.fonte
# MAGIC ORDER BY s.fonte;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT fonte,
# MAGIC        count(*)                       AS na_silver,
# MAGIC        count_if(tipo = 'earthquake')  AS terremotos
# MAGIC FROM sismos.silver.eventos
# MAGIC GROUP BY fonte
# MAGIC ORDER BY fonte;

# COMMAND ----------

# DBTITLE 1,Conferência geral (subqueries)
# MAGIC %sql
# MAGIC SELECT s.fonte,
# MAGIC        s.na_silver,
# MAGIC        (SELECT sum(terremotos) FROM sismos.gold.terremotos_por_mes       WHERE fonte = s.fonte) AS por_mes,
# MAGIC        (SELECT sum(quantidade) FROM sismos.gold.terremotos_por_magnitude WHERE fonte = s.fonte) AS por_magnitude,
# MAGIC        (SELECT sum(quantidade_terremotos) FROM sismos.gold.terremotos_por_regiao    WHERE fonte = s.fonte) AS por_regiao
# MAGIC FROM (SELECT fonte, count(*) AS na_silver FROM sismos.silver.eventos
# MAGIC       WHERE tipo = 'earthquake' GROUP BY fonte) AS s
# MAGIC ORDER BY s.fonte