# 🏦 DataWarehouse

> **Pipeline ETL completo de APIs externas para PostgreSQL com esquema estrela.**

O projeto **DataWarehouse** extrai dados de APIs públicas (CoinGecko, Open Library), transforma e carrega em um data warehouse PostgreSQL com camadas staging, dimensões, fatos e analytics — orquestrado por Apache Airflow em containers.

| | |
|---|---|
| 🐍 **Stack** | Python 3.11, Apache Airflow 2.10 |
| 🗄️ **Banco** | PostgreSQL 16 |
| 🐳 **Deploy** | Podman / Docker |
| 📊 **APIs** | CoinGecko, Open Library |
| 🧪 **Testes** | pytest + coverage |

---

## 🚀 Getting Started

### Pré-requisitos

- Podman / Docker
- Python 3.11+

### Instalação

```bash
# Clonar
git clone https://github.com/DrkCde15/DataWarehouse.git
cd DataWarehouse

# Subir containers
podman compose up -d

# Acessar
# Airflow: http://localhost:8080 (admin/admin)
# PostgreSQL: localhost:5432
```

### Executar DAGs

```bash
# Acessar Airflow UI
open http://localhost:8080

# Ativar DAGs manualmente ou aguardar schedule
```

### Testes

```bash
python -m pytest tests/ -v
python -m pytest tests/ --cov=src --cov-report=term-missing
```

---

## 🏗️ Architecture

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│   CoinGecko     │────▶│   APIClient     │────▶│  DataCleaner    │
│   Open Library  │     │   (extract)     │     │  (transform)    │
└─────────────────┘     └─────────────────┘     └────────┬────────┘
                                                         │
                                                         ▼
                                                ┌─────────────────┐
                                                │ PostgresLoader  │
                                                │    (load)       │
                                                └────────┬────────┘
                                                         │
                                                         ▼
                                                ┌─────────────────┐
                                                │   PostgreSQL    │
                                                │  (data warehouse)│
                                                └─────────────────┘
```

### Fluxo ETL

Cada DAG segue o padrão:

```
start → register_start → extract → transform → load → register_success → end
```

### DAGs Disponíveis

| DAG | Descrição | API |
|-----|-----------|-----|
| `pipeline_etl_api` | ETL principal CoinGecko | `/coins/markets`, `/coins/list` |
| `pipeline_coingecko_global` | Dados globais do mercado | `/global` |
| `pipeline_coingecko_trending` | Moedas em tendência | `/search/trending` |
| `pipeline_openlibrary` | Livros da Open Library | `/search.json` |

---

## 🗄️ Database Schema

### Schemas

| Schema | Função |
|--------|--------|
| `staging` | Dados brutos extraídos |
| `dim` | Tabelas de dimensão |
| `fact` | Tabelas de fatos |
| `metadata` | Controle de ETL |
| `analytics` | Views analíticas |

### Staging Tables

#### `staging.coingecko_coins`
| Coluna | Tipo | Descrição |
|--------|------|-----------|
| coin_id | VARCHAR | ID da moeda |
| symbol | VARCHAR | Símbolo (BTC, ETH) |
| name | VARCHAR | Nome completo |
| current_price | DECIMAL | Preço atual |
| market_cap | BIGINT | Market cap |
| total_volume | BIGINT | Volume 24h |
| price_change_percentage_24h | DECIMAL | Variação 24h |
| ... | ... | 30+ colunas |

#### `staging.openlibrary_books`
| Coluna | Tipo | Descrição |
|--------|------|-----------|
| olid | VARCHAR | Open Library ID |
| title | VARCHAR | Título |
| subject | JSONB | Assuntos |
| authors | JSONB | Autores |
| cover_url | VARCHAR | URL da capa |

### Dimension Tables

#### `dim.dim_coins`
| Coluna | Tipo | Descrição |
|--------|------|-----------|
| coin_id | VARCHAR PK | ID da moeda |
| symbol | VARCHAR | Símbolo |
| name | VARCHAR | Nome |
| image_url | VARCHAR | URL da imagem |

#### `dim.dim_date`
| Coluna | Tipo | Descrição |
|--------|------|-----------|
| date_key | INTEGER PK | YYYYMMDD |
| full_date | DATE | Data completa |
| year | INTEGER | Ano |
| quarter | INTEGER | Trimestre |
| month | INTEGER | Mês |
| day_of_week | INTEGER | Dia da semana |
| is_weekend | BOOLEAN | Fim de semana? |

### Fact Tables

#### `fact.fact_coin_daily`
| Coluna | Tipo | Descrição |
|--------|------|-----------|
| coin_id | VARCHAR FK | Referência à moeda |
| date_key | INTEGER FK | Referência à data |
| current_price | DECIMAL | Preço |
| market_cap | BIGINT | Market cap |
| total_volume | BIGINT | Volume |

### Metadata

#### `metadata.etl_jobs`
| Coluna | Tipo | Descrição |
|--------|------|-----------|
| job_id | SERIAL PK | ID do job |
| job_name | VARCHAR | Nome do DAG |
| status | VARCHAR | running / success / failed |
| start_time | DATETIME | Início |
| end_time | DATETIME | Fim |
| records_extracted | INTEGER | Registros extraídos |
| records_loaded | INTEGER | Registros carregados |

### Analytics Views

| View | Descrição |
|------|-----------|
| `v_coin_daily_summary` | Resumo diário por moeda |
| `v_top_coins_by_market_cap` | Top moedas por market cap |
| `v_weekly_performance` | Performance semanal |
| `v_openlibrary_books_by_subject` | Livros por assunto |
| `v_trending_coins` | Moedas em tendência |
| `v_global_market_summary` | Resumo global do mercado |

---

## ⚙️ Configuration

### Variáveis de Ambiente

```bash
# .env
COINGECKO_BASE_URL=https://api.coingecko.com/api/v3
OPENLIBRARY_BASE_URL=https://openlibrary.org
DB_CONNECTION_STRING=postgresql+psycopg2://postgres:postgres@localhost:5432/data_warehouse
POSTGRES_DB=data_warehouse
POSTGRES_USER=postgres
POSTGRES_PASSWORD=postgres
```

### Airflow Variables

| Variável | Descrição |
|----------|-----------|
| `coingecko_base_url` | URL base da API CoinGecko |
| `coingecko_api_key` | Chave da API (opcional) |
| `openlibrary_base_url` | URL base da Open Library |
| `openlibrary_user_agent` | User-Agent para requests |
| `db_connection_string` | String de conexão PostgreSQL |

---

## 📁 Estrutura do Projeto

```
DataWarehouse/
├── 📄 .env.example
├── 🐳 Containerfile
├── 🐳 docker-compose.yml
├── 📄 requirements.txt
├── 📁 scripts/
│   └── 🚀 init_airflow.sh
├── 📁 src/
│   ├── 📥 extractors/
│   │   └── 🌐 api_client.py
│   ├── 🔄 transformers/
│   │   └── 🧹 cleaner.py
│   └── 📤 loaders/
│       └── 🗄️ postgres_loader.py
├── 📁 sql/
│   ├── 📄 create_tables.sql
│   ├── 📄 populate_dim_fact.sql
│   └── 📄 analytics_views.sql
├── 📁 dags/
│   ├── 🔄 pipeline_dag.py
│   ├── 🔄 pipeline_coingecko_global.py
│   ├── 🔄 pipeline_coingecko_trending.py
│   └── 🔄 pipeline_openlibrary.py
├── 📓 notebooks/
│   ├── 📓 eda_coingecko.ipynb
│   └── 📓 eda_open_library.ipynb
└── 🧪 tests/
    ├── test_api_client.py
    ├── test_cleaner.py
    └── test_postgres_loader.py
```

---

## 🤝 Contributing

1. Fork o projeto
2. Crie uma branch (`git checkout -b feature/nova-feature`)
3. Faça suas alterações
4. Rode os testes (`pytest tests/ -v`)
5. Commit (`git commit -m 'Adiciona nova feature'`)
6. Push (`git push origin feature/nova-feature`)
7. Abra um Pull Request