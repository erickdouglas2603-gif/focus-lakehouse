# Arquitetura · focus-lakehouse

## 1. Pergunta de negócio

- Quanto o mercado erra a previsão do IPCA, e se esse erro diminui à medida que o mês se aproxima?
- Em que períodos o mercado esteve mais incerto, ou seja, quando os analistas mais discordaram entre si?
- **Quem se interessa:** quem decide com base em previsão de inflação (tesouraria de empresas, investidores, reajuste de contratos).
- A Gold de "erro por horizonte" responde a primeira, e a de "incerteza" responde a segunda.

## 2. Fontes de dados

| | Focus (Expectativas de Mercado) | SGS (série 433) |
|---|---|---|
| **O que é** | Estatísticas das previsões de instituições do mercado para o IPCA de cada mês | O IPCA mensal oficial (o que de fato aconteceu) |
| **Endpoint** | `olinda.bcb.gov.br/.../ExpectativaMercadoMensais` (OData) | `api.bcb.gov.br/dados/serie/bcdata.sgs.433/dados` |
| **Chave de acesso** | Não exige | Não exige |
| **Campos principais** | `Indicador`, `Data`, `DataReferencia`, `Media`, `Mediana`, `DesvioPadrao`, `Minimo`, `Maximo`, `numeroRespondentes`, `baseCalculo` | `data`, `valor` |
| **Formato das datas** | `Data` em `yyyy-MM-dd`, `DataReferencia` em `MM/yyyy` | `dd/MM/yyyy` |
| **Filtro incremental** | `$filter=Data gt 'yyyy-MM-dd'` | `dataInicial` e `dataFinal` |

**Particularidades encontradas nos testes:**

- O Olinda exige `%20` nos espaços (com `+`, responde `400`).
- O `valor` do SGS vem como texto.
- O IPCA pode ser negativo (deflação).
- O SGS publica com cerca de um mês e meio de atraso.

## 3. Visão geral das camadas

- **Landing:** será a camada de "prova" do que a API respondeu, podendo ser usada para reconstruir a Bronze caso necessário.
- **Bronze:** camada onde serão armazenados os dados brutos da API, da mesma forma que foram extraídos.
- **Silver:** dados tratados e limpos, corrigindo a tipagem, renomeando campos para que façam sentido e documentando o que é cada campo.
- **Gold:** onde serão respondidas as perguntas de negócio.

## 4. Landing e Bronze (extração incremental)

A extração não grava direto numa tabela: ela grava a resposta da API, byte a byte, em **arquivos na landing** (um volume do Unity Catalog). A **Bronze** é a tabela Delta que o Auto Loader carrega a partir desses arquivos. Assim, a Bronze pode ser reconstruída a partir da landing sem chamar a API de novo.

**Carga inicial e incremental na mesma tabela.** Na primeira execução, a Bronze está vazia e o notebook busca o histórico desde `data_inicial`. Nas execuções seguintes, busca só o que é novo. As duas situações usam o mesmo código.

**Marca d'água.** O ponto de partida de cada execução é calculado pelo próprio notebook: a maior data já carregada na Bronze para aquela fonte. A extração busca apenas registros depois dela (`Data gt '...'` no Focus, `dataInicial` no SGS). Se o Job falhar um dia, a execução seguinte recupera os dias perdidos sozinha. Se rodar duas vezes no mesmo dia, a segunda não encontra nada novo.

**Um arquivo novo por execução.** Cada execução grava um arquivo com a janela de datas no nome, sem sobrescrever os anteriores. O Auto Loader identifica arquivos pelo caminho e ignora um arquivo sobrescrito com o mesmo nome, então sobrescrever esconderia dados novos.

**Um notebook parametrizado para as duas fontes.** O notebook é o mesmo para Focus e SGS e roda uma vez por fonte. O que muda entre elas (endpoint, filtros, formato de datas) fica num dicionário de configuração. Landing, checkpoint e tabela são derivados da fonte, sem escolha manual.

| Parâmetro | Para quê | Exemplo |
|---|---|---|
| `fonte` | Qual API extrair | `focus` ou `sgs` |
| `data_inicial` | Início do histórico, usado só na carga inicial (Bronze vazia) | `2020-01-01` |
| `extrair` | `nao` recarrega a Bronze a partir da landing, sem chamar a API | `sim` ou `nao` |

A marca d'água **não é parâmetro**: ela é calculada a partir dos dados. Se fosse informada de fora, um dia sem execução viraria um buraco permanente.

## 5. Silver (contrato, grão, chave e versão)

A Silver tem duas tabelas, uma por fonte, porque as fontes têm grãos diferentes. As duas são criadas com schema explícito (`CREATE TABLE` com tipos e `COMMENT` em cada coluna), e não com tipos inferidos: o schema declarado é o contrato com quem consome a tabela.

### 5.1 `silver.expectativas` (Focus)

**Grão:** uma linha por **(indicador, data da pesquisa, mês previsto, base de cálculo)**, ou seja, o que o mercado previa, naquele dia, para aquele mês, naquela janela de respostas.

| Coluna | Tipo | Origem | Observação |
|---|---|---|---|
| `indicador` | `STRING` | `Indicador` | Hoje só IPCA; o desenho aceita outros indicadores |
| `data_pesquisa` | `DATE` | `Data` (`yyyy-MM-dd`) | Quando a previsão foi feita |
| `mes_referencia` | `DATE` | `DataReferencia` (`MM/yyyy`) | Mês previsto, guardado como o dia 1º do mês |
| `base_calculo` | `INT` | `baseCalculo` | 0 = respostas dos últimos 30 dias; 1 = últimos 5 dias úteis |
| `horizonte_meses` | `INT` | Calculado | Meses entre `data_pesquisa` e `mes_referencia` |
| `media`, `mediana`, `desvio_padrao`, `minimo`, `maximo` | `DECIMAL(8,4)` | Estatísticas da API | Percentuais exatos, sem erro de arredondamento de ponto flutuante |
| `numero_respondentes` | `INT` | `numeroRespondentes` | Usado nas regras de data quality |
| `_arquivo_origem` | `STRING` | Bronze | Arquivo da landing de onde a linha veio |
| `_extraido_em` | `TIMESTAMP` | Bronze | Momento da extração; é a versão do `MERGE` |
| `_atualizado_na_silver` | `TIMESTAMP` | `MERGE` | Quando a linha foi gravada na Silver |

**Chave:** `(indicador, data_pesquisa, mes_referencia, base_calculo)`. A `base_calculo` faz parte da chave porque a API devolve as duas bases para o mesmo dia e o mesmo mês previsto.

**Versão.** O Focus não tem campo de última atualização: cada registro é a foto de um dia. O critério adotado é **a extração mais recente vence, desde que algum valor tenha mudado** (`s._extraido_em > t._extraido_em` e pelo menos uma estatística diferente). A segunda condição evita reescrever linhas idênticas num reprocessamento e mantém a regra de que a segunda execução do `MERGE` altera 0 linhas.

**Escopo.** As duas bases de cálculo ficam na Silver. A escolha de qual usar é da Gold, que conhece a pergunta. O `baseCalculo` foi interpretado pelos dados: no mesmo dia e mês previsto, a base 0 tinha 95 respondentes e a base 1, 73, o que é coerente com uma janela maior (30 dias) contra uma menor (5 dias úteis).

### 5.2 `silver.ipca_realizado` (SGS)

**Grão:** uma linha por **(indicador, mês)**.

| Coluna | Tipo | Origem | Observação |
|---|---|---|---|
| `indicador` | `STRING` | Configuração | `IPCA` (série 433) |
| `mes_referencia` | `DATE` | `data` (`dd/MM/yyyy`) | Mesmo nome e tipo da tabela de expectativas, para o `JOIN` da Gold |
| `valor_pct` | `DECIMAL(8,4)` | `valor` | A API manda texto; a conversão é feita aqui |
| `_arquivo_origem`, `_extraido_em`, `_atualizado_na_silver` | | | Iguais aos da tabela 5.1 |

**Chave:** `(indicador, mes_referencia)`.

**Versão:** o mesmo critério da 5.1. Se o IBGE revisar um mês, a versão nova substitui a anterior.

### 5.3 Carga incremental da Silver

A Silver não relê a Bronze inteira a cada execução. Ela lê só as linhas novas da Bronze com `readStream` sobre a tabela e um checkpoint próprio, e faz o `MERGE` em cada lote (`foreachBatch`). Antes do `MERGE`, cada lote é deduplicado pela chave (`row_number`, ficando com o `_extraido_em` mais recente), porque o `MERGE` falha se duas linhas da origem casarem com a mesma linha do destino.

## 6. Data quality

As regras abaixo são **candidatas**: cada uma será confirmada (ou descartada) olhando a distribuição real dos dados depois da primeira carga, e os limites numéricos serão tirados dos dados, não de palpite. Para cada regra, o notebook da Silver conta quantas linhas a violam e registra o resultado.

Cada regra tem uma ação definida, de acordo com o que a violação significa:

- **Marcar:** a linha fica na Silver com uma coluna `dq_*` verdadeira, e a Gold decide se usa. Para dados suspeitos, mas plausíveis.
- **Separar:** a linha sai da Silver e vai para uma tabela de rejeitados, com o motivo. Para dados que não podem ser usados.
- **Falhar:** o Job para com erro. Para quebras de contrato, quando continuar produziria resultado errado em silêncio.

| # | Tabela | Regra | Por que | Ação |
|---|---|---|---|---|
| R1 | `expectativas` | `minimo <= mediana <= maximo` e `minimo <= media <= maximo` | Uma estatística fora do intervalo mínimo–máximo é incoerente: a linha não é confiável | Separar (`silver.expectativas_rejeitadas`) |
| R2 | `expectativas` | `numero_respondentes` abaixo de um mínimo | Poucas respostas não representam "o mercado". O mínimo sai da distribuição real | Marcar (`dq_amostra_pequena`) |
| R3 | `expectativas` | Chave completa e datas válidas (`data_pesquisa` e `mes_referencia` convertidas sem nulo) | Sem chave, o `MERGE` não funciona; data que não converte indica mudança de formato na API | Falhar |
| R4 | `ipca_realizado` | Nenhum mês faltando na sequência entre o primeiro e o último mês carregado | Um mês faltando some do `JOIN` da Gold sem nenhum aviso | Falhar |

**O que não vira regra, de propósito:**

- **Valores negativos.** O IPCA pode ser negativo (deflação), e as previsões também. Uma regra "valor ≥ 0" descartaria dados válidos.
- **Horizonte negativo, ainda a verificar.** O IPCA de um mês é divulgado no mês seguinte, então o mercado pode continuar prevendo o mês anterior até a divulgação. Se os dados mostrarem `horizonte_meses = -1`, isso é comportamento esperado, não erro.

## 7. Gold

As duas tabelas são recalculadas inteiras a cada execução (`CREATE OR REPLACE TABLE ... AS SELECT`), porque são pequenas e derivadas da Silver: não há histórico a perder. Ambas usam `base_calculo = 0` (janela de 30 dias, a do Relatório Focus, mais estável) e excluem linhas marcadas pela data quality. Cada tabela tem `COMMENT` e uma conferência de contagem contra a Silver.

**Qual previsão usar.** Para o mesmo mês previsto e o mesmo horizonte, a Silver tem uma previsão por dia útil. Para não dar peso maior a meses com mais dias úteis, a Gold usa uma previsão por mês de pesquisa: a da **última data de pesquisa de cada mês**.

### 7.1 `gold.erro_previsao_por_horizonte`

Responde à pergunta principal. Cruza `silver.expectativas` com `silver.ipca_realizado` por `(indicador, mes_referencia)`, só para meses que já têm o valor realizado.

**Grão:** uma linha por `(indicador, horizonte_meses)`.

| Coluna | O que é |
|---|---|
| `previsoes` | Quantas previsões entraram no cálculo |
| `erro_medio` | Média de (mediana prevista − realizado). Positivo: o mercado superestimou a inflação |
| `erro_absoluto_medio` | Média do erro em módulo: o tamanho do erro, sem compensar acertos para cima e para baixo |
| `acerto_direcao_pct` | Percentual de previsões que acertaram o sinal (inflação ou deflação) |

Se a hipótese estiver certa, `erro_absoluto_medio` cai à medida que `horizonte_meses` diminui.

### 7.2 `gold.incerteza_do_mercado`

Responde à pergunta secundária: quando os analistas mais discordaram entre si.

**Grão:** uma linha por `(indicador, mes_pesquisa, horizonte_meses)`, para horizontes de 0 a 12 meses.

| Coluna | O que é |
|---|---|
| `desvio_padrao_medio` | Dispersão média das previsões no mês |
| `amplitude_media` | Média de (máximo − mínimo) |
| `respondentes_medio` | Quantas instituições responderam, em média |

**Conferência das duas Gold:** o total de previsões usadas em cada tabela tem que ser igual à contagem das linhas correspondentes na Silver, com os mesmos filtros.

## 8. Orquestração (Job e bundle)

O pipeline é um Job descrito num Databricks Asset Bundle (`databricks.yml` + `resources/`), versionado neste repositório e publicado com `databricks bundle deploy`.

```
         ┌──► bronze_focus ──► silver_expectativas ──┐
setup ───┤                                           ├──► gold
         └──► bronze_sgs   ──► silver_ipca_realizado ┘
```

- **`setup` primeiro:** garante catálogo, schemas e volumes com `IF NOT EXISTS`. Custa alguns segundos por execução e faz o pipeline funcionar num workspace novo.

- **Bronzes em paralelo:** cada fonte tem a sua landing, o seu checkpoint e a sua tabela.
- **Silvers em paralelo:** escrevem em tabelas diferentes, então não há conflito de `MERGE` concorrente.
- **Gold depois das duas Silver**, porque cruza as duas fontes.
- **`max_concurrent_runs: 1`:** duas execuções simultâneas fariam dois `MERGE` na mesma tabela.

**Parâmetros do Job** (escolhidos a cada execução, sem novo deploy): `data_inicial` e `extrair`. A `fonte` é fixa em cada task.

**Agendamento:** diário. O SGS só publica o IPCA uma vez por mês, e o Focus publica em lote semanal (em 10/12/2026, o último dado disponível era de 04/12). Na maioria dos dias a marca d'água não encontra nada novo e nada é gravado. Esse é o comportamento esperado.

**Ambiente:** target `dev` em `mode: development`, compute serverless e host do workspace vindo do perfil da CLI, fora do repositório.
