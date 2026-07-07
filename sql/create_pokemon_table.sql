CREATE TABLE IF NOT EXISTS pokemon_data (
    id INTEGER PRIMARY KEY,
    nome VARCHAR(100) NOT NULL,
    tipos VARCHAR(255),
    altura FLOAT,
    peso FLOAT,
    qtd_movimentos INTEGER
);
