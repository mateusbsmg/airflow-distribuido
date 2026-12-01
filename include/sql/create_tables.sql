CREATE TABLE IF NOT EXISTS usuarios (
    id            INTEGER PRIMARY KEY,
    email         VARCHAR(255),
    username      VARCHAR(255),
    nome          VARCHAR(255),
    sobrenome     VARCHAR(255),
    telefone      VARCHAR(50),
    atualizado_em TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS produtos (
    id                   INTEGER PRIMARY KEY,
    titulo               VARCHAR(500) NOT NULL,
    preco                NUMERIC(10, 2) NOT NULL,
    descricao            TEXT,
    categoria            VARCHAR(255),
    imagem_url           VARCHAR(500),
    avaliacao_media      NUMERIC(3, 2),
    avaliacao_quantidade INTEGER,
    atualizado_em        TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS carrinhos (
    id            INTEGER PRIMARY KEY,
    usuario_id    INTEGER NOT NULL REFERENCES usuarios(id),
    data_criacao  TIMESTAMP,
    atualizado_em TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS carrinho_itens (
    carrinho_id INTEGER NOT NULL REFERENCES carrinhos(id) ON DELETE CASCADE,
    produto_id  INTEGER NOT NULL REFERENCES produtos(id),
    quantidade  INTEGER NOT NULL,
    PRIMARY KEY (carrinho_id, produto_id)
);
