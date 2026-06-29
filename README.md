# Letterboxd Events Pipeline (Go + Kafka)

Pipeline de eventos que monitora a atividade no [Letterboxd](https://letterboxd.com)
via **RSS feeds**, publica cada filme assistido/avaliado como evento num tópico
**Kafka** e o consome para gerar estatísticas em tempo real.

A fonte é de fato *streaming*: o producer relê os feeds num intervalo e publica só
o que é novo (dedup pelo `guid` do RSS). Companheiro do projeto Python
[luquitros/letterboxd](https://github.com/luquitros/letterboxd).

## Arquitetura

```
 letterboxd.com/<user>/rss/ ──▶ producer ──▶ Kafka topic ──▶ consumer ──▶ stats.json
        (polling)               (Go)       letterboxd.events   (Go)     (+ logs ao vivo)
```

- **producer** (`cmd/producer`): faz polling dos RSS dos usuários, monta
  `FilmEvent` (JSON) e publica os eventos novos, particionando pela URI do filme
  (`kafka.Hash`). Deduplica pelo `guid` do feed.
- **consumer** (`cmd/consumer`): consome em um *consumer group*, agrega métricas
  (total, watched/rated, média de nota, filmes por década, top 10) e grava
  `data/stats.json` ao encerrar.
- **schema** (`internal/events`): o evento canônico.
- **fonte** (`internal/letterboxd`): `rss.go` (polling do RSS) e `csv.go` (parser
  dos exports, disponível para backfill).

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

# 4. Em outro terminal: producer monitorando um ou mais usuários
go run ./cmd/producer --users luquitros
go run ./cmd/producer --users luquitros,dave --interval 60s
go run ./cmd/producer --users dave --once     # uma passada e sai
```

O producer publica o que estiver no feed na primeira passada (backfill) e, a cada
intervalo, apenas as atividades novas. Ao parar o consumer com `Ctrl+C`, ele grava
o snapshot em `data/stats.json`.

> O RSS expõe só as entradas recentes do diário, não o histórico completo. Para
> ingerir o histórico inteiro, use os exports CSV: o parser em `internal/letterboxd/csv.go`
> (`ReadEvents`) lê `ratings.csv` / `watched.csv` / `diary.csv` exportados em
> **Letterboxd → Settings → Import & Export**.

## Configuração

| Flag         | Env             | Default              | Descrição                          |
|--------------|-----------------|----------------------|------------------------------------|
| `--broker`   | `KAFKA_BROKER`  | `localhost:9092`     | endereço do broker                 |
| `--topic`    | `KAFKA_TOPIC`   | `letterboxd.events`  | tópico                             |
| `--users`    | `LB_USERS`      | `luquitros`          | usuários a monitorar (producer)    |
| `--interval` | —               | `60s`                | intervalo entre polls (producer)   |
| `--once`     | —               | `false`              | um único poll e encerra (producer) |
| `--group`    | `KAFKA_GROUP`   | `letterboxd-analytics` | consumer group                   |
| `--out`      | —               | `./data/stats.json`  | saída das estatísticas (consumer)  |

## Estrutura

```
.
├── cmd/
│   ├── producer/main.go      # polling RSS -> Kafka
│   └── consumer/
│       ├── main.go           # Kafka -> agregação
│       └── stats.go          # acumulador de estatísticas
├── internal/
│   ├── events/event.go       # schema do evento
│   └── letterboxd/
│       ├── rss.go            # fetch + parse dos RSS feeds (fonte streaming)
│       └── csv.go            # parser dos exports CSV (backfill)
├── data/                     # CSVs opcionais + stats.json de saída
├── docker-compose.yml        # Kafka (KRaft) + Kafka UI
└── go.mod
```
