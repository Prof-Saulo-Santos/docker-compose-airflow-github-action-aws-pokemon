FROM apache/airflow:2.10.1-python3.11

USER root
# Instalar curl para baixar o uv e git, além das dependências de build para bibliotecas Python
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    git \
    build-essential \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Instalar o uv
RUN curl -LsSf https://astral.sh/uv/install.sh | env UV_INSTALL_DIR=/usr/local/bin sh

# Copiar os arquivos gerenciados pelo uv (pyproject.toml e uv.lock) para o container
COPY pyproject.toml uv.lock ./

# Instalar as dependências via uv no ambiente do sistema do Airflow
# ATENÇÃO: Fazemos isso ainda como ROOT porque a flag --system tenta gravar na pasta global do Python
RUN uv pip install --system --no-cache aiohttp pandas boto3 python-dotenv psycopg2-binary

# Voltar para o usuário padrão do Airflow para execução segura dos serviços
USER airflow
