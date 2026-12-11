# focus-lakehouse

**Quanto o mercado erra a previsão da inflação, e o erro diminui à medida que o mês se aproxima?**

Pipeline medalhão no Databricks (Free Edition) com duas APIs públicas do Banco Central: as previsões do mercado para o IPCA (Relatório Focus) e o IPCA que de fato aconteceu (SGS). A Gold cruza as duas e mede o erro da previsão por horizonte.

## Fontes

| Fonte | O que traz | API |
|---|---|---|
| **Focus** (Expectativas de Mercado) | Estatísticas diárias das previsões de instituições do mercado para o IPCA de cada mês | `olinda.bcb.gov.br/.../ExpectativaMercadoMensais` (OData, sem chave) |
| **SGS**, série 433 | IPCA mensal realizado | `api.bcb.gov.br/dados/serie/bcdata.sgs.433/dados` (sem chave) |

## Arquitetura

```
API Focus ─┐                                             ┌─► silver.expectativas ──┐
           ├─► landing (volume) ─► Auto Loader ─► bronze ─┤                         ├─► gold.erro_previsao_por_horizonte
API SGS ───┘   arquivos .json       (checkpoint)          └─► silver.ipca_realizado ┘   gold.incerteza_do_mercado
```

| Camada | Objeto | Grão | Como é carregada |
|---|---|---|---|
| Landing | `inflacao.bronze.landing` (volume) | 1 arquivo por janela de extração | Extração **incremental** por marca d'água |
| Bronze | `bronze.focus_raw`, `bronze.sgs_raw` | Focus: 1 linha por arquivo · SGS: 1 linha por mês | Auto Loader (`availableNow`), um checkpoint por fonte |
| Silver | `silver.expectativas` | (indicador, data da pesquisa, mês previsto, base de cálculo) | Streaming da Bronze + `MERGE` por chave e versão |
| Silver | `silver.ipca_realizado` | (indicador, mês) | Idem |
| Gold | `gold.erro_previsao_por_horizonte` | (indicador, horizonte em meses) | `CREATE OR REPLACE` |
| Gold | `gold.incerteza_do_mercado` | (indicador, mês da pesquisa, horizonte) | `CREATE OR REPLACE` |

O documento completo, com o porquê de cada decisão, está em [`docs/ARQUITETURA.md`](docs/ARQUITETURA.md).

## Decisões principais

- **Carga incremental por marca d'água.** A extração busca só o que vem depois da maior data já carregada na Bronze. A marca é calculada a partir dos dados, e não passada como parâmetro: se o Job falhar um dia, a execução seguinte recupera os dias perdidos sozinha.
- **Um arquivo por janela, gravado byte a byte.** A landing é a prova do que a API respondeu, e permite reconstruir a Bronze sem chamar a API.
- **A extração para na primeira falha.** Com marca d'água, pular uma janela que falhou deixaria um buraco permanente. Retry com backoff só para erros temporários (429, 5xx, timeout, falha de conexão); 4xx falha na hora.
- **Chave da `silver.expectativas`:** `(indicador, data_pesquisa, mes_referencia, base_calculo)`. A API devolve duas bases de cálculo (30 dias e 5 dias úteis) para o mesmo dia e mês.
- **Versão do `MERGE`:** o Focus não tem campo de última atualização. Critério adotado: a extração mais recente (`_extraido_em`, data do arquivo na landing) vence, **desde que algum valor tenha mudado**, o que evita reescrever linhas idênticas num reprocessamento.
- **`DECIMAL(8,4)`** para percentuais: exatidão, sem erro de arredondamento de ponto flutuante.

## Data quality (Silver)

| Regra | Verificação | Ação |
|---|---|---|
| R1 | `minimo <= mediana <= maximo` e `minimo <= media <= maximo` | Separa em `silver.expectativas_rejeitadas` |
| R2 | Poucos respondentes (`numero_respondentes < 20`) | Marca `dq_amostra_pequena`; a Gold exclui |
| R3 | Chave completa e datas válidas | Faz o Job falhar |
| R4 | Nenhum mês faltando no IPCA realizado | Faz o Job falhar |

Não viraram regra, de propósito: valores negativos (deflação é real) e horizonte negativo (o mercado segue prevendo o mês anterior até o IBGE divulgar o IPCA).

## Resultados medidos

**Carga inicial (10/12/2026)**

| Fonte | Arquivos na landing | Registros | Período |
|---|---|---|---|
| SGS | 1 | 82 | jan/2020 a out/2026 |
| Focus | 84 (janelas mensais) | 83.232 | 02/01/2020 a 04/12/2026 |

A maior janela mensal do Focus teve 1.150 registros, cerca de 11,5% do limite de 10.000 por chamada.

**Execução incremental seguinte:** marca d'água em 04/12/2026, janela pedida de 05/12 a 10/12, 1 chamada à API, 0 registros novos, nenhuma versão nova na Bronze.

<!-- Preencher com os números do notebook 03_silver (conferências e diagnóstico) e do 04_gold -->
**Silver e Gold:** _a preencher com os números medidos._

## Como rodar

Pré-requisitos: Databricks CLI autenticada num perfil (aqui, `lakehouse`).

```bash
databricks bundle validate -p lakehouse
databricks bundle deploy   -p lakehouse
databricks bundle run focus_lakehouse -p lakehouse                      # padrão: extrair=sim
databricks bundle run focus_lakehouse -p lakehouse --params extrair=nao # recarrega sem chamar as APIs
```

O Job tem 6 tasks: `setup` → `bronze_focus` e `bronze_sgs` (em paralelo) → `silver_expectativas` e `silver_ipca_realizado` (em paralelo, tabelas diferentes) → `gold`.

## Estrutura do repositório

```
notebooks/
  00_teste_api           validação das APIs antes do desenho
  01_setup_catalogo      catálogo, schemas e volumes (idempotente)
  02_bronze_ingestao     extração incremental + Auto Loader (parâmetro fonte)
  03_silver              contrato, data quality e MERGE incremental (parâmetro fonte)
  04_gold                as duas tabelas de resposta e as conferências
resources/               o Job do bundle
docs/ARQUITETURA.md      spec da arquitetura
databricks.yml           o bundle
```
