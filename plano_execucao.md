# Plano de Execução: Pipeline Pokémon & Estimativa de Custos AWS

Este documento detalha a estratégia de implementação e arquitetura na AWS para o projeto de extração de dados da PokéAPI, considerando as restrições de volumetria, frequência de execução e ciclo de vida dos dados.

---

## 1. Arquitetura da Solução

Para atender aos requisitos de orquestração (Airflow), conteinerização (Docker) e armazenamento (Banco de Dados e Data Lake AWS), a seguinte arquitetura é proposta:

*   **Ingestão e Processamento:** Python script orquestrado pelo Apache Airflow (rodando em Docker).
*   **Gerenciamento de Pacotes:** Utilização do **`uv`** (astral) para gerenciar o ambiente virtual e as dependências Python de forma extremamente rápida, garantindo que o Airflow e os scripts tenham os pacotes corretos de forma isolada.
*   **Banco de Dados (Hot Data):** AWS RDS (PostgreSQL) para consultas rápidas dos dados extraídos (ID, Nome, Tipos, Altura, Peso, Qtd Movimentos).
*   **Data Lake / Armazenamento Bruto (AWS S3):** Para armazenar os dados brutos (JSONs completos) e garantir o ciclo de vida (Warm/Cold).
*   **CI/CD:** GitHub Actions para validação de código, linting e checagem de dependências.

---

## 2. Modelagem de Dados Relacional

A tabela no banco de dados (RDS PostgreSQL) será estruturada da seguinte forma:

| Coluna | Tipo | Descrição |
| :--- | :--- | :--- |
| `id` | INTEGER | ID do Pokémon (Chave Primária) |
| `nome` | VARCHAR(100) | Nome do Pokémon |
| `tipos` | VARCHAR(255) | Tipos separados por vírgula (ex: "grass, poison") |
| `altura` | FLOAT | Altura do Pokémon |
| `peso` | FLOAT | Peso do Pokémon |
| `qtd_movimentos` | INTEGER | Quantidade de movimentos que pode aprender |

---

## 3. Análise de Volumetria e Ciclo de Vida (AWS S3)

### Premissas de Volumetria
*   **Quantidade de registros atuais:** ~1.155 URLs (Pokémon de 1 a 905 e 10001 a 10249).
*   **Tamanho médio do JSON bruto:** ~150 KB (estimativa baseada na API original de Pokémon).
*   **Carga Diária Original:** 1.155 * 150 KB = ~173 MB / dia.
*   **Multiplicador Exigido (100x):** 173 MB * 100 = **~17.3 GB / dia**.

### Ciclo de Vida dos Dados (Lifecycle Policy)
Os dados brutos JSON serão armazenados no Amazon S3 seguindo a regra estipulada:
*   **Mês 1 a 6 (Acesso frequente/infrequente):** S3 Standard ou S3 Standard-IA (Infrequent Access). *Assumiremos S3 Standard nos primeiros 30 dias, caindo para Standard-IA do mês 2 ao 6.*
*   **Mês 7 a 12 (Acesso raro - Cold Storage):** S3 Glacier Flexible Retrieval (armazenamento de longo prazo barato, retido por até 1 ano).
*   **Após 1 ano (365 dias):** Exclusão automática.

### Estimativa de Custos de Armazenamento (Visão Anual - Região us-east-1)
Com 17.3 GB diários, temos aproximadamente **519 GB por mês**.

1.  **S3 Standard (Mês 1):** 519 GB * ~$0.023/GB = **~$11.93 / mês**
2.  **S3 Standard-IA (Mês 2 a 6 - Warm):** O dado acumula. No mês 6, teremos ~2.5 TB em IA.
    *   Custo Standard-IA: ~$0.0125/GB.
    *   Custo no pico do mês 6: 2595 GB * $0.0125 = **~$32.43 / mês**
3.  **S3 Glacier (Mês 7 a 12 - Cold):** Os dados passam para Glacier após 6 meses.
    *   Custo Glacier: ~$0.0036/GB.
    *   No mês 12, teremos ~2.5 TB em Glacier = **~$9.34 / mês**.

*Custo Total Anual Estimado de Armazenamento Bruto (S3): ~ $250 a $300* (variando conforme a rampa de acúmulo).

---

## 4. Plano de Implementação (Fases)

### Fase 1: Preparação do Ambiente com UV e Docker
1. Inicializar o projeto localmente utilizando o `uv` (`uv init` / `uv add apache-airflow requests`) para garantir a gestão veloz das bibliotecas.
2. Desenvolver o `docker-compose.yml` para levantar o Apache Airflow e um banco de dados PostgreSQL local para desenvolvimento, mapeando as dependências do `uv` para dentro do container.
3. Criar os buckets e banco na AWS de forma manual ou via script Python (Boto3).

### Fase 2: Desenvolvimento do Pipeline (Python/Airflow)
1. Criar o script de extração assíncrono (usando `aiohttp` ou paralelismo) para não sobrecarregar a rede.
2. Desenvolver a DAG do Airflow estruturada nas seguintes tasks:
   * **`extract_data`**: Varre `pokemon.txt`, faz requests na PokéAPI.
   * **`transform_data`**: Filtra as 6 variáveis necessárias (ID, Nome, Tipos, Altura, Peso, Qtd Movimentos).
   * **`load_data_db`**: Salva os dados transformados no Banco de Dados.
   * **`upload_raw_to_s3` (Simulado):** Salvaria o payload inteiro JSON bruto no S3 para manter o Data Lake populado (simulação do volume 100x).

### Fase 3: Documentação e CI/CD
1. Preparar o `README.md` detalhando as decisões.
2. Descrever a transição do lifecycle na AWS (como as políticas foram configuradas).
3. Configurar GitHub Actions utilizando o `uv` no workflow (ação `astral-sh/setup-uv`) para rodar linters (como Ruff) e testar se a DAG do Airflow compila corretamente antes do merge.
