// Command producer lê exports CSV do Letterboxd e publica cada filme/avaliação
// como um evento JSON em um tópico Kafka.
//
// Uso:
//
//	go run ./cmd/producer
//	go run ./cmd/producer --dir ./data --rate 200ms --loop
//
// Configuração por flags ou variáveis de ambiente:
//
//	KAFKA_BROKER  (default localhost:9092)
//	KAFKA_TOPIC   (default letterboxd.events)
//	LB_USER       (default luquitros)
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/luquitros/letterboxd-pipeline/internal/events"
	"github.com/luquitros/letterboxd-pipeline/internal/letterboxd"
	"github.com/segmentio/kafka-go"
)

func main() {
	var (
		broker = flag.String("broker", env("KAFKA_BROKER", "localhost:9092"), "endereço do broker Kafka")
		topic  = flag.String("topic", env("KAFKA_TOPIC", "letterboxd.events"), "tópico de destino")
		user   = flag.String("user", env("LB_USER", "luquitros"), "handle do usuário no Letterboxd")
		dir    = flag.String("dir", "./data", "diretório com os CSVs de export")
		rate   = flag.Duration("rate", 0, "intervalo entre eventos (ex: 200ms) para simular streaming; 0 = o mais rápido possível")
		loop   = flag.Bool("loop", false, "republica os eventos em loop infinito")
	)
	flag.Parse()

	// Carrega eventos de todos os CSVs conhecidos presentes no diretório.
	all, err := loadAll(*dir, *user)
	if err != nil {
		log.Fatalf("erro carregando CSVs: %v", err)
	}
	if len(all) == 0 {
		log.Fatalf("nenhum evento encontrado em %s (esperado watched.csv, ratings.csv ou diary.csv)", *dir)
	}
	log.Printf("carregados %d eventos de %s", len(all), *dir)

	w := &kafka.Writer{
		Addr:                   kafka.TCP(*broker),
		Topic:                  *topic,
		Balancer:               &kafka.Hash{}, // particiona pela chave (URI do filme)
		AllowAutoTopicCreation: true,
		BatchTimeout:           50 * time.Millisecond,
	}
	defer w.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var sent int
	for {
		for _, ev := range all {
			if ctx.Err() != nil {
				log.Printf("encerrando: %d eventos publicados", sent)
				return
			}
			if err := publish(ctx, w, ev); err != nil {
				log.Printf("falha ao publicar %q: %v", ev.Film, err)
				continue
			}
			sent++
			if *rate > 0 {
				select {
				case <-time.After(*rate):
				case <-ctx.Done():
				}
			}
		}
		if !*loop {
			break
		}
	}
	log.Printf("concluído: %d eventos publicados em %q", sent, *topic)
}

func publish(ctx context.Context, w *kafka.Writer, ev events.FilmEvent) error {
	payload, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	return w.WriteMessages(ctx, kafka.Message{
		Key:   []byte(ev.Key()),
		Value: payload,
	})
}

// loadAll lê todos os CSVs de export reconhecidos no diretório.
func loadAll(dir, user string) ([]events.FilmEvent, error) {
	var all []events.FilmEvent
	for _, name := range []string{"ratings.csv", "diary.csv", "watched.csv"} {
		path := filepath.Join(dir, name)
		if _, err := os.Stat(path); err != nil {
			continue // arquivo opcional, ignora se ausente
		}
		evs, err := letterboxd.ReadEvents(path, user)
		if err != nil {
			return nil, err
		}
		log.Printf("  %s: %d eventos", name, len(evs))
		all = append(all, evs...)
	}
	return all, nil
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
