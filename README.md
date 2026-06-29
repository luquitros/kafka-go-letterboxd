# Letterboxd Events Pipeline (Go + Kafka)

Pipeline de eventos que ingere o histórico de filmes do [Letterboxd](https://letterboxd.com)
— a partir dos exports CSV (`watched.csv`, `ratings.csv`, `diary.csv`) — publica cada
filme/avaliação como evento num tópico **Kafka** e os consome para gerar estatísticas
em tempo real.

Companheiro do projeto Python [luquitros/letterboxd](https://github.com/luquitros/letterboxd),
que gera o dashboard a partir dos mesmos CSVs.

## Arquitetura

```
 data/*.csv ──▶ producer ──▶ Kafka topic ──▶ consumer ──▶ stats.json
 (export LB)    (Go)        letterboxd.events   (Go)        (+ logs em tempo real)
```

- **producer** (`cmd/producer`): lê os CSVs, monta `FilmEvent` (JSON) e publica,
  particionando pela URI do filme (`kafka.Hash`).
- **consumer** (`cmd/consumer`): consome em um *consumer group*, agrega métricas
  (total, watched/rated, média de nota, filmes por década, top 10) e grava
  `data/stats.json` ao encerrar.
- **schema** (`internal/events`): o evento canônico.
- **parser** (`internal/letterboxd`): leitura dos CSVs por nome de coluna.

## Pré-requisitos

- [Go 1.23+](https://go.dev/dl/)
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (para o Kafka)

> Nenhum dos dois está instalado nesta máquina ainda — instale antes de rodar.

## Como rodar

```bash
# 1. Sobe o Kafka (KRaft) + UI web
docker compose up -d
#    broker -> localhost:9092   |   UI -> http://localhost:8080

# 2. Baixa as dependências Go e gera o go.sum
go mod tidy

# 3. Em um terminal: consumer (deixe rodando)
go run ./cmd/consumer

# 4. Em outro terminal: producer
go run ./cmd/producer
#    ou simulando streaming, em loop:
go run ./cmd/producer --rate 300ms --loop
```

Ao parar o consumer com `Ctrl+C`, ele grava o snapshot em `data/stats.json`.

## Usando seus dados reais

Exporte seus dados em **Letterboxd → Settings → Import & Export → Export Your Data**
e copie `ratings.csv` / `watched.csv` / `diary.csv` para `data/` (substituindo os
samples). O parser identifica as colunas pelo cabeçalho oficial do export.

## Configuração

| Flag         | Env             | Default              | Descrição                          |
|--------------|-----------------|----------------------|------------------------------------|
| `--broker`   | `KAFKA_BROKER`  | `localhost:9092`     | endereço do broker                 |
| `--topic`    | `KAFKA_TOPIC`   | `letterboxd.events`  | tópico                             |
| `--user`     | `LB_USER`       | `luquitros`          | handle do usuário (producer)       |
| `--dir`      | —               | `./data`             | diretório dos CSVs (producer)      |
| `--rate`     | —               | `0`                  | intervalo entre eventos (producer) |
| `--loop`     | —               | `false`              | republica em loop (producer)       |
| `--group`    | `KAFKA_GROUP`   | `letterboxd-analytics` | consumer group                   |
| `--out`      | —               | `./data/stats.json`  | saída das estatísticas (consumer)  |

## Estrutura

```
.
├── cmd/
│   ├── producer/main.go      # ingestão CSV -> Kafka
│   └── consumer/
│       ├── main.go           # Kafka -> agregação
│       └── stats.go          # acumulador de estatísticas
├── internal/
│   ├── events/event.go       # schema do evento
│   └── letterboxd/csv.go     # parser dos exports
├── data/                     # CSVs de entrada + stats.json de saída
├── docker-compose.yml        # Kafka (KRaft) + Kafka UI
└── go.mod
```
