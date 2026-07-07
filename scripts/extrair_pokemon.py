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
