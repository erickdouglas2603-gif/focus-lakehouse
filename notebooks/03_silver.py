# Databricks notebook source
# MAGIC %md
# MAGIC # 03_silver · da Bronze para a Silver, com contrato, data quality e MERGE incremental
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetro** | `fonte`: `focus` → `inflacao.silver.expectativas` · `sgs` → `inflacao.silver.ipca_realizado` |
# MAGIC | **Lê** | Só as linhas **novas** da Bronze da fonte (`readStream` sobre a tabela, com checkpoint próprio) |
# MAGIC | **Grava** | `MERGE` por chave; a versão é `_extraido_em`, e só atualiza se algum valor mudou |
# MAGIC | **Data quality** | R1 separa (rejeitados), R2 marca (`dq_amostra_pequena`), R3 e R4 fazem o Job falhar |
# MAGIC | **Regra** | Rodar de novo sem dado novo não grava nada. Reprocessar a Bronze inteira altera 0 linhas |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · O contrato
# MAGIC Schema explícito, com `COMMENT` em cada coluna. `PRIMARY KEY` é informativa (quem garante a unicidade é o
# MAGIC `MERGE`). O Change Data Feed fica ligado desde a criação: se a fonte revisar um valor, o antes e o depois ficam
# MAGIC registrados.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS inflacao.silver.expectativas (
# MAGIC   indicador             STRING        NOT NULL COMMENT 'Indicador previsto. Hoje só IPCA',
# MAGIC   data_pesquisa         DATE          NOT NULL COMMENT 'Quando a previsão foi feita (Data na API Focus)',
# MAGIC   mes_referencia        DATE          NOT NULL COMMENT 'Mês previsto, como o dia 1º do mês (DataReferencia MM/yyyy na API)',
# MAGIC   base_calculo          INT           NOT NULL COMMENT '0 = respostas dos últimos 30 dias; 1 = últimos 5 dias úteis',
# MAGIC   horizonte_meses       INT           COMMENT 'Meses entre o mês da pesquisa e o mês previsto. Negativo = previsão de mês já encerrado, ainda sem IPCA divulgado',
# MAGIC   media                 DECIMAL(8,4)  COMMENT 'Média das previsões, em % no mês',
# MAGIC   mediana               DECIMAL(8,4)  COMMENT 'Mediana das previsões, em % no mês. É a estatística usada pelo Relatório Focus',
# MAGIC   desvio_padrao         DECIMAL(8,4)  COMMENT 'Desvio padrão das previsões: mede o quanto o mercado discorda',
# MAGIC   minimo                DECIMAL(8,4)  COMMENT 'Menor previsão, em % no mês',
# MAGIC   maximo                DECIMAL(8,4)  COMMENT 'Maior previsão, em % no mês',
# MAGIC   numero_respondentes   INT           COMMENT 'Quantas instituições entraram na estatística',
# MAGIC   dq_amostra_pequena    BOOLEAN       COMMENT 'Regra R2: poucos respondentes. A linha fica, e a Gold decide se usa',
# MAGIC   _arquivo_origem       STRING        COMMENT 'Arquivo da landing de onde a versão atual veio',
# MAGIC   _extraido_em          TIMESTAMP     COMMENT 'Momento da extração (data do arquivo). É a versão do MERGE',
# MAGIC   _atualizado_na_silver TIMESTAMP     COMMENT 'Quando o MERGE gravou esta versão',
# MAGIC   CONSTRAINT expectativas_pk PRIMARY KEY (indicador, data_pesquisa, mes_referencia, base_calculo)
# MAGIC )
# MAGIC COMMENT 'Expectativas do mercado (Focus/BCB): uma linha por indicador, data da pesquisa, mês previsto e base de cálculo'
# MAGIC TBLPROPERTIES (delta.enableChangeDataFeed = true);
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS inflacao.silver.expectativas_rejeitadas (
# MAGIC   indicador             STRING        COMMENT 'Chave da linha rejeitada',
# MAGIC   data_pesquisa         DATE          COMMENT 'Chave da linha rejeitada',
# MAGIC   mes_referencia        DATE          COMMENT 'Chave da linha rejeitada',
# MAGIC   base_calculo          INT           COMMENT 'Chave da linha rejeitada',
# MAGIC   motivo                STRING        COMMENT 'Regra violada',
# MAGIC   media                 DECIMAL(8,4),
# MAGIC   mediana               DECIMAL(8,4),
# MAGIC   minimo                DECIMAL(8,4),
# MAGIC   maximo                DECIMAL(8,4),
# MAGIC   _arquivo_origem       STRING,
# MAGIC   _extraido_em          TIMESTAMP,
# MAGIC   _rejeitado_em         TIMESTAMP     COMMENT 'Quando a linha foi separada'
# MAGIC )
# MAGIC COMMENT 'Linhas do Focus separadas pela regra R1 (estatística fora do intervalo mínimo–máximo). Não entram na Silver';
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS inflacao.silver.ipca_realizado (
# MAGIC   indicador             STRING        NOT NULL COMMENT 'Indicador. Hoje só IPCA (série SGS 433)',
# MAGIC   mes_referencia        DATE          NOT NULL COMMENT 'Mês do índice, como o dia 1º do mês. Mesmo nome e tipo da Silver de expectativas, para o JOIN',
# MAGIC   valor_pct             DECIMAL(8,4)  COMMENT 'Variação mensal do IPCA, em %. A API manda texto; a conversão é feita aqui',
# MAGIC   _arquivo_origem       STRING        COMMENT 'Arquivo da landing de onde a versão atual veio',
# MAGIC   _extraido_em          TIMESTAMP     COMMENT 'Momento da extração (data do arquivo). É a versão do MERGE',
# MAGIC   _atualizado_na_silver TIMESTAMP     COMMENT 'Quando o MERGE gravou esta versão',
# MAGIC   CONSTRAINT ipca_realizado_pk PRIMARY KEY (indicador, mes_referencia)
# MAGIC )
# MAGIC COMMENT 'IPCA mensal realizado (SGS/BCB, série 433): uma linha por indicador e mês'
# MAGIC TBLPROPERTIES (delta.enableChangeDataFeed = true);

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.dropdown("fonte", "focus", ["focus", "sgs"])
# "sim" roda as seções 5 (análise do dado) e 6 (prova de idempotência). No Job fica "nao":
# a prova reprocessa a Bronze inteira, o que contraria a carga incremental do dia a dia.
dbutils.widgets.dropdown("diagnostico", "nao", ["nao", "sim"])
FONTE       = dbutils.widgets.get("fonte")
DIAGNOSTICO = dbutils.widgets.get("diagnostico") == "sim"
CATALOGO = "inflacao"

# R2: mínimo de respondentes para a previsão representar "o mercado".
# Valor escolhido a partir da distribuição real (ver a seção 5, "análise do dado").
LIMITE_RESPONDENTES = 20

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Tradução por fonte
# MAGIC Cada fonte tem um normalizador que traduz a Bronze para o contrato da Silver. O resto do notebook
# MAGIC (data quality, deduplicação, `MERGE`) é comum.

# COMMAND ----------

def normalizar_focus(df):
    """Bronze do Focus: 1 linha por arquivo, registros dentro do array `value`."""
    return (df
        .select(F.explode("value").alias("v"), "_source_file", "_extraido_em")
        .select(
            F.col("v.Indicador").alias("indicador"),
            F.to_date(F.col("v.Data").cast("string")).alias("data_pesquisa"),
            # DataReferencia vem como MM/yyyy: vira o dia 1º do mês
            F.to_date(F.concat(F.lit("01/"), F.col("v.DataReferencia")), "dd/MM/yyyy").alias("mes_referencia"),
            F.col("v.baseCalculo").cast("int").alias("base_calculo"),
            F.col("v.Media").cast("decimal(8,4)").alias("media"),
            F.col("v.Mediana").cast("decimal(8,4)").alias("mediana"),
            F.col("v.DesvioPadrao").cast("decimal(8,4)").alias("desvio_padrao"),
            F.col("v.Minimo").cast("decimal(8,4)").alias("minimo"),
            F.col("v.Maximo").cast("decimal(8,4)").alias("maximo"),
            F.col("v.numeroRespondentes").cast("int").alias("numero_respondentes"),
            F.col("_source_file").alias("_arquivo_origem"),
            "_extraido_em",
        )
        .withColumn("horizonte_meses",
                    F.months_between("mes_referencia", F.trunc("data_pesquisa", "MM")).cast("int")))


def normalizar_sgs(df):
    """Bronze do SGS: 1 linha por mês, com data (dd/MM/yyyy) e valor (texto)."""
    return df.select(
        F.lit("IPCA").alias("indicador"),
        F.to_date("data", "dd/MM/yyyy").alias("mes_referencia"),
        F.col("valor").cast("decimal(8,4)").alias("valor_pct"),
        F.col("_source_file").alias("_arquivo_origem"),
        "_extraido_em",
    )


FONTES = {
    "focus": {
        "silver": f"{CATALOGO}.silver.expectativas",
        "normalizar": normalizar_focus,
        "chave": ["indicador", "data_pesquisa", "mes_referencia", "base_calculo"],
        "valores": ["media", "mediana", "desvio_padrao", "minimo", "maximo", "numero_respondentes"],
    },
    "sgs": {
        "silver": f"{CATALOGO}.silver.ipca_realizado",
        "normalizar": normalizar_sgs,
        "chave": ["indicador", "mes_referencia"],
        "valores": ["valor_pct"],
    },
}
CFG        = FONTES[FONTE]
BRONZE     = f"{CATALOGO}.bronze.{FONTE}_raw"
SILVER     = CFG["silver"]
REJEITADOS = f"{CATALOGO}.silver.expectativas_rejeitadas"
CKPT       = f"/Volumes/{CATALOGO}/silver/checkpoints/{FONTE}"
COLUNAS    = spark.table(SILVER).columns          # o contrato, lido da própria tabela

print(f"fonte={FONTE}  {BRONZE} -> {SILVER}\n  checkpoint: {CKPT}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Data quality + deduplicação + MERGE, aplicados a cada lote
# MAGIC
# MAGIC | Regra | Fonte | Verificação | Ação |
# MAGIC |---|---|---|---|
# MAGIC | R1 | focus | `minimo <= mediana <= maximo` e `minimo <= media <= maximo` | **Separar** em `expectativas_rejeitadas` |
# MAGIC | R2 | focus | `numero_respondentes < LIMITE_RESPONDENTES` | **Marcar** `dq_amostra_pequena` |
# MAGIC | R3 | ambas | Chave completa (inclui datas que não converteram) | **Falhar** o Job |
# MAGIC | R4 | sgs | Nenhum mês faltando na sequência da Silver | **Falhar** o Job (verificado no fim, seção 4) |
# MAGIC
# MAGIC **Versão:** a extração mais recente vence (`_extraido_em`), e só se algum valor mudou. Sem a segunda condição,
# MAGIC um reprocessamento reescreveria linhas idênticas.

# COMMAND ----------

def processar_lote(lote, lote_id):
    sessao = lote.sparkSession
    eventos = CFG["normalizar"](lote)
    chave, valores = CFG["chave"], CFG["valores"]

    # R3 · chave completa: se não, o contrato com a API quebrou (ex.: formato de data mudou)
    sem_chave = eventos.where(" OR ".join(f"{c} IS NULL" for c in chave)).count()
    if sem_chave:
        raise ValueError(f"R3 · lote {lote_id}: {sem_chave} linha(s) com chave nula ou data que não converteu")

    if FONTE == "focus":
        # R1 · estatística fora do intervalo mínimo–máximo: separar
        coerente = ((F.col("minimo") <= F.col("mediana")) & (F.col("mediana") <= F.col("maximo")) &
                    (F.col("minimo") <= F.col("media"))   & (F.col("media")   <= F.col("maximo")))
        incoerente = F.coalesce(~coerente, F.lit(False))
        rejeitados = (eventos.where(incoerente)
                      .select("indicador", "data_pesquisa", "mes_referencia", "base_calculo",
                              F.lit("R1: estatística fora do intervalo mínimo–máximo").alias("motivo"),
                              "media", "mediana", "minimo", "maximo", "_arquivo_origem", "_extraido_em",
                              F.current_timestamp().alias("_rejeitado_em")))
        rejeitados.createOrReplaceTempView("rejeitados_lote")
        sessao.sql(f"""
            MERGE INTO {REJEITADOS} AS t USING rejeitados_lote AS s
            ON t.indicador = s.indicador AND t.data_pesquisa = s.data_pesquisa
               AND t.mes_referencia = s.mes_referencia AND t.base_calculo = s.base_calculo
            WHEN NOT MATCHED THEN INSERT *
        """)
        eventos = eventos.where(~incoerente)

        # R2 · amostra pequena: marcar
        eventos = eventos.withColumn("dq_amostra_pequena",
                                     F.coalesce(F.col("numero_respondentes") < LIMITE_RESPONDENTES, F.lit(True)))

    # Deduplicação: o MERGE falha se duas linhas da origem casarem com a mesma linha do destino
    mais_nova = Window.partitionBy(*chave).orderBy(F.col("_extraido_em").desc(), F.col("_arquivo_origem").desc())
    origem = (eventos
              .withColumn("_ordem", F.row_number().over(mais_nova)).where("_ordem = 1").drop("_ordem")
              .withColumn("_atualizado_na_silver", F.current_timestamp())
              .select(*COLUNAS))                    # mesma ordem e mesmos nomes da tabela, ou erro aqui
    origem.createOrReplaceTempView("origem")

    casa      = " AND ".join(f"t.{c} = s.{c}" for c in chave)
    diferente = " OR ".join(f"NOT (s.{c} <=> t.{c})" for c in valores + (["dq_amostra_pequena"] if FONTE == "focus" else []))
    return sessao.sql(f"""
        MERGE INTO {SILVER} AS t
        USING origem AS s
        ON {casa}
        WHEN MATCHED AND s._extraido_em > t._extraido_em AND ({diferente}) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Carga incremental: só as linhas novas da Bronze
# MAGIC O `readStream` sobre a tabela Bronze lê só o que entrou desde a última execução (o checkpoint guarda até onde
# MAGIC já leu). Cada lote passa pelo `processar_lote`. Sem linha nova na Bronze, nenhum lote é processado.

# COMMAND ----------

antes = spark.table(SILVER).count()

(spark.readStream.table(BRONZE)
    .writeStream
    .foreachBatch(processar_lote)
    .option("checkpointLocation", CKPT)
    .trigger(availableNow=True)
    .start()
    .awaitTermination())

depois = spark.table(SILVER).count()
print(f"{SILVER}\n  nesta execução: {depois - antes} linhas novas\n  total:          {depois} linhas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Conferências: Silver contra Bronze, e as regras de data quality

# COMMAND ----------

if FONTE == "focus":
    bronze_chaves = spark.sql(f"""
        SELECT count(DISTINCT v.Indicador, v.Data, v.DataReferencia, v.baseCalculo) AS n
        FROM (SELECT explode(value) AS v FROM {BRONZE})""").first().n
    rejeitadas = spark.table(REJEITADOS).count()
    marcadas   = spark.table(SILVER).where("dq_amostra_pequena").count()
    na_silver  = spark.table(SILVER).count()
    print(f"chaves distintas na Bronze: {bronze_chaves:,}")
    print(f"na Silver:                  {na_silver:,}")
    print(f"rejeitadas (R1):            {rejeitadas:,}")
    print(f"Silver + rejeitadas = Bronze? {na_silver + rejeitadas == bronze_chaves}")
    print(f"marcadas com amostra pequena (R2, < {LIMITE_RESPONDENTES} respondentes): {marcadas:,}")
else:
    bronze_meses = spark.sql(f"SELECT count(DISTINCT data) AS n FROM {BRONZE}").first().n
    na_silver = spark.table(SILVER).count()
    print(f"meses distintos na Bronze: {bronze_meses}  ·  na Silver: {na_silver}  ·  bate? {bronze_meses == na_silver}")

    # R4 · nenhum mês faltando: falhar
    r = spark.sql(f"""
        SELECT min(mes_referencia) AS ini, max(mes_referencia) AS fim, count(*) AS meses,
               CAST(months_between(max(mes_referencia), min(mes_referencia)) AS INT) + 1 AS esperado
        FROM {SILVER}""").first()
    print(f"R4 · de {r.ini} a {r.fim}: {r.meses} meses, esperado {r.esperado}")
    if r.meses != r.esperado:
        raise ValueError(f"R4 · faltam {r.esperado - r.meses} mês(es) na sequência do IPCA realizado")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Análise do dado (base das regras de data quality)
# MAGIC As regras saem do dado, e não de palpite. Esta seção mostra a distribuição que justifica cada uma.
# MAGIC Roda só com `diagnostico = sim`.

# COMMAND ----------

if DIAGNOSTICO and FONTE == "focus":
    # R2: como se distribui o número de respondentes? O limite precisa ficar abaixo do comportamento normal
    display(spark.sql(f"""
        SELECT base_calculo,
               min(numero_respondentes) AS minimo,
               percentile_approx(numero_respondentes, 0.01) AS p01,
               percentile_approx(numero_respondentes, 0.05) AS p05,
               percentile_approx(numero_respondentes, 0.50) AS mediana,
               max(numero_respondentes) AS maximo,
               count_if(numero_respondentes < {LIMITE_RESPONDENTES}) AS abaixo_do_limite,
               count(*) AS total
        FROM {SILVER} GROUP BY base_calculo ORDER BY base_calculo"""))

    # Horizonte: existe previsão para mês já encerrado (horizonte negativo)? E até quantos meses à frente?
    display(spark.sql(f"""
        SELECT horizonte_meses, count(*) AS linhas
        FROM {SILVER} GROUP BY horizonte_meses ORDER BY horizonte_meses"""))

    # Registros por dia: o padrão de ~50 por dia útil vale sempre?
    display(spark.sql(f"""
        SELECT linhas_no_dia, count(*) AS dias
        FROM (SELECT data_pesquisa, count(*) AS linhas_no_dia FROM {SILVER} GROUP BY data_pesquisa)
        GROUP BY linhas_no_dia ORDER BY dias DESC"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · Prova de idempotência do MERGE
# MAGIC Reprocessa a Bronze **inteira** pelo mesmo caminho do streaming. Como nenhuma linha chegou com versão mais nova
# MAGIC e valores diferentes, o `MERGE` deve mostrar `num_affected_rows = 0` (e a contagem não muda).

# COMMAND ----------

if DIAGNOSTICO:
    antes = spark.table(SILVER).count()
    resultado = processar_lote(spark.table(BRONZE), -1)     # o MERGE devolve as métricas
    display(resultado)
    print(f"linhas antes: {antes:,}  depois: {spark.table(SILVER).count():,}")
else:
    print("diagnostico=nao: prova de idempotência não executada")
