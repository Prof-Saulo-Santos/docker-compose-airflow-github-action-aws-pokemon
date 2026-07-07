# Guia Passo a Passo: Execução do Pipeline Pokémon

Este documento contém todos os comandos de terminal necessários para construir o projeto do zero, estruturados em fases cronológicas.

---

## FASE 1: Preparação do Ambiente Base (Git e UV)

Nesta fase, criamos o esqueleto do projeto e inicializamos o gerenciador de pacotes rápido `uv`.

```bash
# 1. Acesse a pasta raiz do projeto
cd /home/saulo/mba/eml41/

# 2. Inicialize um repositório Git (caso ainda não seja um)
git init

# 3. Crie a estrutura de diretórios do projeto
mkdir -p airflow/dags airflow/logs airflow/plugins scripts sql .github/workflows

# 4. Inicialize o projeto Python usando o uv
uv init

# 5. Adicione as dependências essenciais do projeto usando o uv
uv add apache-airflow aiohttp pandas boto3 psycopg2-binary python-dotenv
```

---

## FASE 2: Configuração da Infraestrutura Local (Docker e Airflow)

Vamos criar a infraestrutura para rodar o Airflow e o Banco de Dados PostgreSQL localmente usando Docker.

```bash
# 1. Acesse a pasta do projeto (garantindo o diretório certo)
cd /home/saulo/mba/eml41/

# 2. Configure as variáveis de ambiente necessárias para o Airflow
echo "AIRFLOW_UID=$(id -u)" > .env

# (Opcional) Crie o arquivo docker-compose.yml e Dockerfile. 
# Aqui você usaria o seu editor (como o VSCode) para preencher o conteúdo.
touch docker-compose.yml Dockerfile

# 3. Após preencher o docker-compose.yml, inicialize o banco de dados do Airflow
docker compose up airflow-init

# 4. Inicie todos os serviços em background (Airflow + PostgreSQL)
docker compose up -d

# 5. Verifique se os containeres estão rodando corretamente
docker ps

# 6. IA, depois de eu ter executado todos os comandos acima, voce me pediu para executar:
docker compose up airflow-init 

```

---

## FASE 3: Criação do Banco de Dados Alvo (PostgreSQL)

Com o banco de dados rodando (no Docker ou na AWS), precisamos criar a tabela relacional.

```bash
# 1. Crie o arquivo SQL para a estrutura da tabela
touch sql/create_pokemon_table.sql

# Abra esse arquivo create_pokemon_table.sql no seu VSCode e cole a estrutura da nossa tabela lá dentro (lembre-se de salvar o arquivo depois de colar):

```sql
CREATE TABLE pokemon_data (
    id INTEGER PRIMARY KEY,
    name VARCHAR(255),
    types JSONB,
    height INTEGER,
    weight INTEGER,
    moves JSONB
);


```

### Agora, mande o PostgreSQL ler esse arquivo e criar a tabela dentro do banco executando este comando no seu terminal (Substitua as credenciais se necessário):

```bash
docker exec -i eml41-postgres-1 psql -U airflow -d airflow < sql/create_pokemon_table.sql
```
### Se der tudo certo, o terminal vai te responder com uma mensagem de sucesso: CREATE TABLE.

---

## FASE 4: Criação e Teste do Script de Ingestão

### Agora, vamos focar no script que lê o `pokemon.txt`, faz requisições à API e trata os JSONs.

### Por que vamos criar um arquivo para extrair os dados do pokemon e salva-lo na pasta `scripts` ao invés de colocar todo o codigo dentro da DAG?
-Excelente pergunta! Essa é uma dúvida de arquitetura de software (e de engenharia de dados) que diferencia projetos amadores de projetos profissionais.

Você está absolutamente certo, essa extração vai ser executada por uma task na nossa DAG. No entanto, eu optei por colocar toda a lógica pesada de código num script isolado (extrair_pokemon.py) em vez de escrever tudo direto dentro do arquivo da DAG (dag_pokemon.py) por 3 motivos cruciais (Boas Práticas de Engenharia de Dados):

1. Separação de Responsabilidades (O Princípio de Responsabilidade Única)
No mundo do Airflow, existe uma regra de ouro: O arquivo da DAG não deve fazer o trabalho pesado, ele deve apenas "orquestrar" quem faz. Se você coloca centenas de linhas de código, conexões de banco e lógicas complexas direto no arquivo da DAG, a interface do Airflow fica lenta (pois o Scheduler lê esse arquivo a todo segundo) e o código fica difícil de dar manutenção. A DAG tem que ser como um Maestro: ela não toca os instrumentos, ela apenas aponta e manda a banda tocar. Nós vamos usar a DAG apenas para mandar o Airflow rodar esse script usando um BashOperator.

2. Facilidade de Teste e Depuração
Quando a gente está programando, os erros vão acontecer. Se o código da extração estivesse agarrado dentro da DAG do Airflow, para você testar se o download da PokéAPI funciona, você teria que entrar no painel do Airflow, ligar a DAG, rodar a Task, esperar a interface carregar e ficar caçando o erro nos logs do site. Deixando o script isolado, você testa ele no seu próprio terminal (uv run python scripts/extrair_pokemon.py). Se ele brilhar no terminal local, nós temos 100% de certeza que ele vai brilhar quando o Airflow chamá-lo amanhã!

3. Conflitos de Assincronismo (asyncio)
Como precisamos baixar os pokémons super rápido (assincronamente), o código Python usa a biblioteca asyncio que gerencia uma "fila de requisições simultâneas". O Airflow tradicionalmente trabalha de forma "síncrona" por debaixo dos panos nas suas tasks. Tentar enfiar um fluxo asyncio bruto dentro de um PythonOperator comum dentro do Airflow costuma gerar conflitos e travamentos nas "Workers". Separar isso resolve o problema de vez.

---

```bash
# 1. Vamos criar o script em Python que faz a extração rápida dos 1.155 Pokémons. 
#Passo 1: Crie o arquivo no terminal:
touch scripts/extrair_pokemon.py

# 2. Escreva o código Python usando aiohttp para requisições assíncronas 
# e boto3 para enviar os dados brutos ao Amazon S3.

import asyncio
import aiohttp
import psycopg2
import os

# Configurações do Banco de Dados
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_USER = os.getenv("DB_USER", "airflow")
DB_PASS = os.getenv("DB_PASS", "airflow")
DB_NAME = os.getenv("DB_NAME", "airflow")
DB_PORT = os.getenv("DB_PORT", "5432")

# Arquivo fonte com as URLs
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
POKEMON_URLS_FILE = os.path.join(BASE_DIR, 'pokemon.txt')

# Função que busca os dados na API assincronamente
async def fetch_pokemon_data(session, url, semaphore):
    async with semaphore: # Limita concorrência para a API não nos bloquear
        try:
            async with session.get(url) as response:
                if response.status == 200:
                    data = await response.json()
                    
                    pokemon_id = data.get('id')
                    nome = data.get('name')
                    tipos = ", ".join([t['type']['name'] for t in data.get('types', [])])
                    altura = data.get('height')
                    peso = data.get('weight')
                    qtd_movimentos = len(data.get('moves', []))
                    
                    return (pokemon_id, nome, tipos, altura, peso, qtd_movimentos)
                else:
                    return None
        except Exception as e:
            return None

# Função Principal
async def main():
    if not os.path.exists(POKEMON_URLS_FILE):
        return

    with open(POKEMON_URLS_FILE, 'r') as f:
        urls = [line.strip() for line in f.readlines() if line.strip()]

    print(f"Iniciando extração de {len(urls)} URLs na PokéAPI...")
    
    semaphore = asyncio.Semaphore(30) # No máximo 30 requisições simultâneas
    
    async with aiohttp.ClientSession() as session:
        tasks = [fetch_pokemon_data(session, url, semaphore) for url in urls]
        results = await asyncio.gather(*tasks) # Junta os resultados paralelos
        
    valid_results = [r for r in results if r is not None]
    print(f"Extração concluída: {len(valid_results)} pokémons obtidos!")
    
    # Inserção em lote (executemany) no banco de dados
    try:
        conn = psycopg2.connect(host=DB_HOST, user=DB_USER, password=DB_PASS, dbname=DB_NAME, port=DB_PORT)
        cursor = conn.cursor()
        
        insert_query = """
            INSERT INTO pokemon_data (id, nome, tipos, altura, peso, qtd_movimentos)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (id) DO UPDATE SET
                nome = EXCLUDED.nome, tipos = EXCLUDED.tipos,
                altura = EXCLUDED.altura, peso = EXCLUDED.peso,
                qtd_movimentos = EXCLUDED.qtd_movimentos;
        """
        
        cursor.executemany(insert_query, valid_results)
        conn.commit()
        cursor.close()
        conn.close()
        print("Dados inseridos com sucesso na tabela do PostgreSQL!")
    except Exception as e:
        print(f"Erro no banco: {e}")

if __name__ == "__main__":
    asyncio.run(main())


# 3. Teste o script localmente, utilizando o ambiente do uv!
uv run python scripts/extrair_pokemon.py

# O resultado deve ser:
# Iniciando extração de 1155 URLs na PokéAPI...
# Extração concluída: 1154 pokémons obtidos!
# Dados inseridos com sucesso na tabela do PostgreSQL!



# 4. Crie a DAG do Airflow
touch airflow/dags/dag_pokemon.py

# 5. Cole o codigo abaixo dentro do arquivo dag_pokemon.py

from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import os

default_args = {
    'owner': 'saulo',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'pokemon_pipeline_etl',
    default_args=default_args,
    description='ETL diário dos dados da PokéAPI',
    schedule_interval='@daily',
    start_date=datetime(2026, 7, 7),
    catchup=False,
    tags=['pokemon', 'api', 'etl'],
) as dag:

    # A Task que orquestra o script isolado
    executar_script_extracao = BashOperator(
        task_id='extrair_e_carregar_dados',
        # Lembra que a pasta scripts está em /opt/airflow/scripts dentro do Docker
        bash_command='python /opt/airflow/scripts/extrair_pokemon.py',
        env={
            **os.environ,
            'DB_HOST': 'postgres', # Aqui a gente avisa o Python que no Docker o banco chama 'postgres'
            'DB_USER': 'airflow',
            'DB_PASS': 'airflow',
            'DB_NAME': 'airflow'
        }
    )

    executar_script_extracao

# 6. Mova/Configure a DAG e observe ela aparecendo na interface do Airflow (localhost:8080/8081)
# A linha 46 do arquivo docker-compose.yml tem a senha (admin) registrada para rodar o airflow

```

---

## FASE 5: Versionamento e CI/CD (GitHub Actions)

Finalizando, vamos enviar o código para o GitHub e configurar a integração contínua (CI).

```bash
# 1. Crie o arquivo de CI/CD para o GitHub Actions
touch .github/workflows/ci.yml

# No VSCode, configure o yaml para usar o setup do 'uv' (astral-sh/setup-uv)
# e validar a sintaxe da DAG. Ele cria uma máquina virtual no GitHub toda vez que você enviar seu código. Lá dentro, ele instala o uv (nosso gerenciador super rápido) e roda uma verificação de sintaxe para ter certeza de que nossos scripts não têm erros de digitação. É a essência da "Integração Contínua" (CI).

```bash
name: Pokemon Pipeline CI

on:
  push:
    branches: [ "main" ]
  pull_request:
    branches: [ "main" ]

jobs:
  build-and-test:
    runs-on: ubuntu-latest

    steps:
    - name: Checkout do Código
      uses: actions/checkout@v4

    - name: Configurar Python
      uses: actions/setup-python@v5
      with:
        python-version: "3.13"

    - name: Instalar o gerenciador uv
      run: curl -LsSf https://astral.sh/uv/install.sh | sh

    - name: Instalar dependências do projeto
      run: uv sync

    - name: Validar Sintaxe do Python (Lint básico)
      run: |
        uv run python -m py_compile scripts/extrair_pokemon.py
        uv run python -m py_compile airflow/dags/dag_pokemon.py
```

Depois de salvar o arquivo, basta rodar os comandos do git no terminal:

# 2. Adicione todos os arquivos gerados ao controle de versão
git add .

# 3. Salve um snapshot (commit) inicial
git commit -m "feat: configuração inicial, uv, docker e scripts de extração"

# 4. Vincule o repositório remoto do GitHub (se ainda não fez)
# (Substitua a URL abaixo pela URL do seu repositório no GitHub)
git remote add origin git@github-saulo:seu-usuario/nome-do-repositorio.git

# 5. Envie o código para o repositório remoto
git push -u origin main
```
