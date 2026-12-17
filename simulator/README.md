# Simulador de origem

Simula os sistemas de uma fábrica de notebooks fictícia, a **EVA**. A fábrica compra placas-mãe de fornecedores e monta os notebooks em três linhas de produção. O simulador faz o papel dos sistemas de origem: gera os arquivos que esses sistemas exportariam e os entrega no landing.

Ele é independente do Airflow e do Databricks, como um sistema externo de verdade que só grava arquivos num bucket. Usa apenas a biblioteca padrão do Python (3.10+), sem dependências.

## Uso

```bash
python simulator/simulator.py                                      # lote de ontem (D-1) → Volume
python simulator/simulator.py --date 2026-12-10                    # um dia específico (backfill)
python simulator/simulator.py --local data/landing                 # grava local, sem Databricks
python simulator/simulator.py --seed 7 --taxa-sujeira 0.2          # outra massa, mais suja
```

| Opção | Padrão | O que faz |
|---|---|---|
| `--date` | ontem | data de negócio do lote |
| `--local` | — | grava nesta pasta em vez de enviar ao Databricks |
| `--seed` | `42` | semente: mesma data + mesma seed = mesmo conteúdo |
| `--taxa-sujeira` | `0.05` | probabilidade de cada registro sair sujo, duplicado ou atrasado |

Para enviar ao Databricks, o simulador lê o host e o token da variável `AIRFLOW_CONN_DATABRICKS_DEFAULT` do `.env` da raiz, a mesma Connection que o Airflow usa. O Volume `eva.landing.raw` precisa existir.

## Sistemas e entidades

### ERP: CSV com `;` e decimal com vírgula

**`fornecedores`**: cadastro. Toda carga traz o **snapshot completo**.

| Campo | Exemplo |
|---|---|
| `fornecedor_id` | `F01` |
| `nome` | `Placatec Ltda` |
| `pais` | `BR` |
| `lead_time_dias` | `7` |
| `ativo` | `True` |

**`recebimentos`**: evento. São os lotes de placas que chegaram no dia. Cada fornecedor entrega em cerca de 60% dos dias. Num dia sem entregas, o arquivo sai só com o cabeçalho.

| Campo | Exemplo |
|---|---|
| `recebimento_id` | `RC-20261214-F01` |
| `data_recebimento` | `2026-12-14` |
| `fornecedor_id` | `F01` |
| `lote_placa` | `LT-20261214-F01` |
| `quantidade` | `1450` |
| `custo_unitario` | `294,48` |

### MES: JSON Lines

**`producao`**: evento. Um registro por linha (`L1` a `L3`) e turno (`A` 6h, `B` 14h, `C` 22h), ou seja, 9 por dia. Cada turno usa um lote de placa recebido nos 5 dias anteriores.

```json
{"evento_id": "PR-20261216-L1-B", "data_producao": "2026-12-16", "linha": "L1", "turno": "B",
 "modelo": "EVA Pro 14", "lote_placa": "LT-20261212-F01",
 "inicio": "2026-12-16T14:00:00-04:00", "fim": "2026-12-16T22:00:00-04:00",
 "qtd_planejada": 100, "qtd_produzida": 87, "qtd_reprovada": 2, "defeito_principal": "TELA_MORTA"}
```

A reprovação depende da **qualidade do fornecedor** do lote. Cada fornecedor tem uma taxa de defeito própria, de 1% (F01) a 5% (F05). É isso que a camada gold vai revelar ao cruzar produção, lote e fornecedor.

### Relação entre as entidades

```
fornecedores ──< recebimentos ──< producao
 fornecedor_id     lote_placa
```

## Arquivos no landing

```
/Volumes/eva/landing/raw/          (ou a pasta de --local)
├── erp/fornecedores/<data>/fornecedores_<timestamp>.csv
├── erp/recebimentos/<data>/recebimentos_<timestamp>.csv
└── mes/producao/<data>/producao_<timestamp>.jsonl
```

- `<data>` é a data de negócio do lote, e `<timestamp>` é o momento do envio.
- Um arquivo nunca é sobrescrito. Rodar a mesma data de novo cria outro arquivo com o mesmo conteúdo, o que simula um **reenvio**. A silver precisa remover os duplicados.

## Sujeira proposital

Cada registro tem `--taxa-sujeira` de chance de sofrer um dos problemas abaixo, que a camada silver precisa tratar:

| Problema | Onde | Exemplo |
|---|---|---|
| Duplicado exato | todas | a mesma linha duas vezes |
| Campo obrigatório nulo | fornecedores, recebimentos, producao | `pais` vazio, `fornecedor_id` vazio, `qtd_reprovada: null` |
| Número como texto | recebimentos, producao | `"1.250"`, `"120"` |
| Texto fora do padrão | fornecedores | `"  PLACATEC LTDA "`, `"7 dias"` |
| Data em formato BR | recebimentos, producao | `14/12/2026` |
| Chave órfã | recebimentos, producao | `fornecedor_id = F99`, `lote_placa = LT-00000000-F00` |
| Schema drift | producao | campo extra `operador` |
| Registro atrasado | recebimentos, producao | registro de D-2 que chega no arquivo de D |

O registro atrasado funciona assim: ele é retido no arquivo do seu dia e entregue 2 dias depois, então a produção pode citar um lote cujo recebimento ainda não chegou.

## Como funciona por dentro

- **Funções puras por entidade** (`fornecedores`, `recebimentos`, `producao`): geram os dados limpos de uma data. O gerador aleatório é semeado com `seed + entidade + data`, então qualquer dia pode ser gerado de novo, em qualquer ordem, com o mesmo resultado. É assim que a produção consegue citar lotes de dias anteriores sem guardar estado.
- **`gerar(data)`**: monta o lote do dia. Junta os registros do dia que não foram retidos com os atrasados de D-2 e aplica a sujeira e os duplicados.
- **`arquivos(data)`**: serializa em CSV ou JSON Lines e define os caminhos.
- **`enviar(...)`**: faz um `PUT` na Files API (`/api/2.0/fs/files/Volumes/...`) com `overwrite=false`.

## Teste

```bash
python tests/test_simulator.py
```

O teste confere que a geração é reproduzível, que os lotes da produção existem nos recebimentos, que os registros atrasados aparecem 2 dias depois e que o formato do CSV do ERP está certo.
