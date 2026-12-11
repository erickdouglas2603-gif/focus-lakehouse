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

**Silver (conferência contra a Bronze)**

| Tabela | Na Bronze | Na Silver | Rejeitadas (R1) | Bate? |
|---|---|---|---|---|
| `silver.expectativas` | 83.232 chaves distintas | 83.232 | 0 | Sim |
| `silver.ipca_realizado` | 82 meses distintos | 82 | n/a | Sim |

**Idempotência:** reprocessar a Bronze inteira pelo mesmo `MERGE` resultou em `num_affected_rows = 0` nas duas tabelas (83.232 e 82 linhas antes e depois). Uma segunda execução do streaming, sem linha nova na Bronze, gravou 0 linhas.

**Data quality, com o dado que justificou cada regra**

| Regra | Violações | Leitura |
|---|---|---|
| R1 · estatística fora do intervalo | 0 | A regra fica como proteção: nenhuma linha incoerente no histórico |
| R2 · menos de 20 respondentes | 465 (195 na base 0, 270 na base 1) | O limite fica abaixo do percentil 1% das duas bases (33 e 22 respondentes), então marca só a cauda extrema. Mínimo observado: 2 respondentes |
| R3 · chave nula ou data inválida | 0 | Contrato da API preservado |
| R4 · mês faltando no IPCA | 0 | 82 meses de jan/2020 a out/2026, 82 esperados |

**O que a análise mostrou e não virou regra**

- **Horizonte negativo existe:** 1.014 linhas com `horizonte_meses = -1`, ou seja, previsões para o mês anterior, feitas antes de o IBGE divulgar o IPCA. É comportamento esperado.
- **Horizonte vai até 24 meses** à frente.
- **Linhas por dia:** 1.476 dias com 50 linhas (25 meses previstos × 2 bases) e 262 dias com 36 linhas (18 meses × 2 bases). 1.476 × 50 + 262 × 36 = 83.232, o total exato. É uma diferença de cobertura de horizonte entre os dias, não um erro.

**Gold (conferência contra a Silver)**

| Tabela | Esperado da Silver | Na Gold | Bate? |
|---|---|---|---|
| `gold.erro_previsao_por_horizonte` | 1.748 previsões | 1.748 | Sim |
| `gold.incerteza_do_mercado` | 1.092 previsões | 1.092 | Sim |

## Resposta: quanto o mercado erra

Erro da mediana do Focus contra o IPCA realizado, em pontos percentuais do IPCA mensal (jan/2020 a out/2026, base de 30 dias, última pesquisa de cada mês):

| Horizonte (meses antes) | Previsões | Erro médio | Erro absoluto médio |
|---|---|---|---|
| -1 (mês já encerrado, antes da divulgação) | 82 | -0,0198 | 0,0764 |
| 0 (o próprio mês) | 82 | -0,0287 | 0,0898 |
| 1 | 81 | -0,0768 | 0,2145 |
| 2 | 80 | -0,0793 | 0,2887 |
| 3 | 79 | -0,0979 | 0,3086 |
| 6 | 76 | -0,1432 | 0,3225 |
| 12 | 70 | -0,1444 | 0,3083 |
| 17 | 65 | -0,1587 | 0,3085 |

- **Sim, o erro diminui à medida que o mês se aproxima, mas só nos últimos meses.** O erro absoluto fica estável em torno de 0,31 a 0,32 entre 3 e 17 meses antes, cai para 0,21 a um mês, e para cerca de 0,08 a 0,09 no próprio mês e no mês anterior à divulgação.
- **O mercado subestimou a inflação no período:** o erro médio é negativo em todos os horizontes, e mais negativo quanto mais longe (de -0,03 no próprio mês a cerca de -0,15 a partir de 6 meses).

**Ressalva (viés de composição).** Cada horizonte compara um conjunto diferente de meses previstos. Nos horizontes de 18 a 24 meses o número de previsões cai (52 a 46), porque em 262 dias o Focus só trazia previsões até 17 meses à frente, e o erro absoluto aparece menor (cerca de 0,20). Isso reflete outros meses no denominador, não uma previsão melhor a longo prazo. Por isso a conclusão acima usa os horizontes de -1 a 17, com amostras parecidas (82 a 65 previsões).

**Incerteza:** para o horizonte de 12 meses, quatro dos dez meses de maior desvio padrão entre as previsões estão em 2022.

## Como rodar

Pré-requisitos: Databricks CLI autenticada num perfil (aqui, `lakehouse`).

```bash
databricks bundle validate -p lakehouse
databricks bundle deploy   -p lakehouse
databricks bundle run focus_lakehouse -p lakehouse                      # padrão: extrair=sim
databricks bundle run focus_lakehouse -p lakehouse --params extrair=nao # recarrega sem chamar as APIs
```

O Job tem 6 tasks: `setup` → `bronze_focus` e `bronze_sgs` (em paralelo) → `silver_expectativas` e `silver_ipca_realizado` (em paralelo, tabelas diferentes) → `gold`.

Execução completa pelo bundle em 10/12/2026 (`--params extrair=nao`): as 6 tasks terminaram com sucesso, cada uma entre 21 e 30 segundos.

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
