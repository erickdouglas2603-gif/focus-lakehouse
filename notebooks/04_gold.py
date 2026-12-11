# Databricks notebook source
# MAGIC %md
# MAGIC # 04_gold · as respostas
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Entra** | `inflacao.silver.expectativas` e `inflacao.silver.ipca_realizado` |
# MAGIC | **Sai** | `inflacao.gold.erro_previsao_por_horizonte` e `inflacao.gold.incerteza_do_mercado` |
# MAGIC | **Regra** | `CREATE OR REPLACE`: pequenas e derivadas da Silver, recalculadas inteiras a cada execução |
# MAGIC | **Filtros** | `base_calculo = 0` (janela de 30 dias, a do Relatório Focus) e sem `dq_amostra_pequena` |
# MAGIC
# MAGIC **Uma previsão por mês de pesquisa.** Para o mesmo mês previsto e o mesmo horizonte, a Silver tem uma previsão por
# MAGIC dia útil. A Gold usa a da **última data de pesquisa de cada mês**, para que meses com mais dias úteis não pesem mais.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS inflacao.gold;
# MAGIC
# MAGIC -- A base comum das duas Gold: uma previsão por (indicador, mês previsto, mês da pesquisa), a última do mês
# MAGIC CREATE OR REPLACE TEMP VIEW previsoes_fim_de_mes AS
# MAGIC SELECT *
# MAGIC FROM (
# MAGIC   SELECT e.*,
# MAGIC          CAST(date_trunc('MONTH', data_pesquisa) AS DATE) AS mes_pesquisa,
# MAGIC          row_number() OVER (PARTITION BY indicador, mes_referencia, date_trunc('MONTH', data_pesquisa)
# MAGIC                             ORDER BY data_pesquisa DESC) AS ordem
# MAGIC   FROM inflacao.silver.expectativas e
# MAGIC   WHERE base_calculo = 0
# MAGIC     AND NOT dq_amostra_pequena
# MAGIC )
# MAGIC WHERE ordem = 1;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Quanto o mercado erra, por horizonte
# MAGIC Cruza a previsão (mediana) com o IPCA realizado do mesmo mês. Só entram meses que já têm o valor realizado.
# MAGIC - `erro_medio` positivo: o mercado **superestimou** a inflação; negativo: subestimou.
# MAGIC - `erro_absoluto_medio`: o tamanho do erro, sem compensar erros para cima e para baixo.
# MAGIC - Se a hipótese estiver certa, `erro_absoluto_medio` cai à medida que o horizonte diminui.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE inflacao.gold.erro_previsao_por_horizonte
# MAGIC COMMENT 'Erro da previsão do IPCA (mediana do Focus, base de 30 dias, última pesquisa de cada mês) contra o IPCA realizado (SGS), por horizonte em meses. Erro positivo = o mercado superestimou'
# MAGIC AS
# MAGIC SELECT p.indicador,
# MAGIC        p.horizonte_meses,
# MAGIC        count(*)                                                          AS previsoes,
# MAGIC        round(avg(p.mediana - r.valor_pct), 4)                            AS erro_medio,
# MAGIC        round(avg(abs(p.mediana - r.valor_pct)), 4)                       AS erro_absoluto_medio,
# MAGIC        round(100 * avg(CASE WHEN sign(p.mediana) = sign(r.valor_pct) THEN 1 ELSE 0 END), 1) AS acerto_direcao_pct
# MAGIC FROM previsoes_fim_de_mes p
# MAGIC JOIN inflacao.silver.ipca_realizado r
# MAGIC   ON p.indicador = r.indicador AND p.mes_referencia = r.mes_referencia
# MAGIC GROUP BY p.indicador, p.horizonte_meses;
# MAGIC
# MAGIC SELECT * FROM inflacao.gold.erro_previsao_por_horizonte ORDER BY indicador, horizonte_meses;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Quando o mercado esteve mais incerto
# MAGIC Dispersão das previsões por mês de pesquisa e horizonte (0 a 12 meses).

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE inflacao.gold.incerteza_do_mercado
# MAGIC COMMENT 'Dispersão das previsões do IPCA (Focus, base de 30 dias, última pesquisa de cada mês) por mês de pesquisa e horizonte de 0 a 12 meses'
# MAGIC AS
# MAGIC SELECT indicador,
# MAGIC        mes_pesquisa,
# MAGIC        horizonte_meses,
# MAGIC        count(*)                              AS previsoes,
# MAGIC        round(avg(desvio_padrao), 4)          AS desvio_padrao_medio,
# MAGIC        round(avg(maximo - minimo), 4)        AS amplitude_media,
# MAGIC        round(avg(numero_respondentes), 1)    AS respondentes_medio
# MAGIC FROM previsoes_fim_de_mes
# MAGIC WHERE horizonte_meses BETWEEN 0 AND 12
# MAGIC GROUP BY indicador, mes_pesquisa, horizonte_meses;
# MAGIC
# MAGIC -- Os 10 meses de maior incerteza para o horizonte de 12 meses
# MAGIC SELECT * FROM inflacao.gold.incerteza_do_mercado
# MAGIC WHERE horizonte_meses = 12
# MAGIC ORDER BY desvio_padrao_medio DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Conferências: Gold contra Silver
# MAGIC Cada Gold tem que somar, em `previsoes`, exatamente as linhas da Silver que deveriam entrar nela.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'erro_previsao_por_horizonte' AS gold,
# MAGIC        (SELECT count(*) FROM previsoes_fim_de_mes p
# MAGIC           JOIN inflacao.silver.ipca_realizado r
# MAGIC             ON p.indicador = r.indicador AND p.mes_referencia = r.mes_referencia) AS esperado_da_silver,
# MAGIC        (SELECT sum(previsoes) FROM inflacao.gold.erro_previsao_por_horizonte)  AS na_gold
# MAGIC UNION ALL
# MAGIC SELECT 'incerteza_do_mercado',
# MAGIC        (SELECT count(*) FROM previsoes_fim_de_mes WHERE horizonte_meses BETWEEN 0 AND 12),
# MAGIC        (SELECT sum(previsoes) FROM inflacao.gold.incerteza_do_mercado);
