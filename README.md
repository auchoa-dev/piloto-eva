# PoC Airdata

Projeto de demonstração, não comercial, de um pipeline de dados **orquestrado pelo Apache Airflow** e **processado no Databricks**, usando apenas ferramentas gratuitas.

## Objetivo

Mostrar, de forma inicial e conceitual, os padrões usados em projetos reais com Databricks e Airflow:

- **Separação de responsabilidades:** o Airflow orquestra (agenda, dispara, monitora, valida) e o Databricks processa os dados. O Airflow não processa dados.
- **Arquitetura medallion** (bronze → silver → gold) com tabelas **Delta Lake** governadas pelo **Unity Catalog**.
- **Infraestrutura como código:** o job Databricks é definido num **Databricks Asset Bundle** e versionado no Git.
- **Qualidade:** validação dos dados na camada gold depois de cada execução e testes automatizados das DAGs.

## Arquitetura

```
┌──────────────────────────┐        REST API (token)        ┌────────────────────────────────────────────┐
│  Airflow 3 (Docker local)│ ─────────────────────────────▶ │  Databricks Free Edition (serverless)      │
│                          │                                │                                            │
│  DAG pipeline_eva        │   DatabricksRunNowOperator     │  Job "pipeline_eva" (Lakeflow Jobs)        │
│   ├─ run_databricks_job  │   ◀── status: sucesso/falha    │   ├─ bronze  → ingestão bruta              │
│   └─ validate_gold       │                                │   ├─ silver  → limpeza e tipagem           │
│                          │   DatabricksSqlOperator        │   └─ gold    → agregações de negócio       │
│                          │ ─────────────────────────────▶ │                                            │
└──────────────────────────┘        (SQL Warehouse)         │  Unity Catalog — catálogo eva              │
                                                            │   ├─ volume landing  (arquivos brutos)     │
                                                            │   ├─ schema bronze   (Delta)               │
                                                            │   ├─ schema silver   (Delta)               │
                                                            │   └─ schema gold     (Delta)               │
                                                            └────────────────────────────────────────────┘
```

### Fluxo

1. O Airflow dispara o job `pipeline_eva` no Databricks pelo `DatabricksRunNowOperator`. O triggerer acompanha a execução sem ocupar um slot de worker.
2. O job roda três tasks em sequência, em Python/PySpark no compute serverless:
   - **bronze:** lê os dados de origem e grava como estão, com metadados de ingestão.
   - **silver:** remove duplicados e nulos, corrige tipos e padroniza colunas.
   - **gold:** gera as tabelas agregadas que o negócio consome.
3. Ao fim do job, o Airflow roda uma query de validação na camada gold pelo `DatabricksSqlOperator`. Se a validação falhar, a DAG falha.

### Componentes

| Componente | Ferramenta | Papel |
|---|---|---|
| Orquestração | Apache Airflow 3.4 (Docker) | Agenda, dispara, monitora e valida |
| Processamento | Databricks Free Edition (serverless) | Executa as transformações em PySpark |
| Armazenamento | Delta Lake + Unity Catalog | Tabelas bronze, silver e gold com governança e lineage |
| Landing | Volume do Unity Catalog | Recebe os arquivos brutos (substitui o S3 na demo) |
| Dados de exemplo | `samples.nyctaxi.trips` | Dataset que já vem no Databricks |
| Integração | `apache-airflow-providers-databricks` | Operators e Connection do Databricks no Airflow |

### Serviços do `docker-compose.yml`

| Serviço | Função |
|---|---|
| `postgres` | Banco de metadados do Airflow |
| `airflow-init` | Migra o banco e cria o usuário admin, depois encerra |
| `airflow-apiserver` | UI, REST API e Execution API em http://localhost:8080 |
| `airflow-scheduler` | Agenda as DAGs e executa as tasks (LocalExecutor) |
| `airflow-dag-processor` | Faz o parse dos arquivos em `dags/` |
| `airflow-triggerer` | Acompanha as tasks deferrable, como a espera pelo job Databricks |

## Versão de produção (desenho, fora da demo)

Em produção, o landing seria um **bucket S3** registrado no Unity Catalog como *external location*, com ingestão incremental por **Auto Loader**. Para o código, basta trocar o caminho `/Volumes/eva/landing/...` por `s3://...`. A demo não usa S3 porque a Free Edition não permite storage customizado e restringe a saída para a internet.

Outras mudanças para produção: autenticação do Airflow por *service principal* (OAuth) em vez de token pessoal, CeleryExecutor ou KubernetesExecutor para escalar o Airflow e ambientes separados (dev/prod) pelos *targets* do Asset Bundle.

## Limites da Databricks Free Edition

- Somente compute serverless. Linguagens Python e SQL; R e Scala não são suportados.
- Uma SQL Warehouse, no tamanho 2X-Small.
- No máximo 5 tasks de job rodando ao mesmo tempo por conta.
- Política de uso justo: se o limite de uso for excedido, o compute fica desligado até o fim do dia.
- Uso não comercial, sem SLA e sem suporte.

Referência: [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations).

## Como rodar

Pré-requisitos: Docker Desktop e uma conta na [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition).

1. No Databricks, gere um token em *Settings → Developer → Access tokens*.
2. Copie `.env.example` para `.env` e preencha a URL do workspace e o token.
3. Suba o Airflow:
   ```bash
   docker compose up -d
   ```
4. Acesse http://localhost:8080 com o usuário `airflow` e a senha `airflow`.

Para parar: `docker compose down`. Para apagar também o banco do Airflow: `docker compose down -v`.

## Estrutura

```
piloto-eva/
├── docker-compose.yml   # Airflow 3 + Postgres
├── .env.example         # modelo da Connection com o Databricks
├── dags/                # DAGs do Airflow                       (próximo passo)
├── databricks/          # Asset Bundle e código bronze/silver/gold (próximo passo)
└── tests/               # testes das DAGs                        (próximo passo)
```
