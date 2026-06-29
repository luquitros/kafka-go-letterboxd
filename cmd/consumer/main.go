// Command consumer lê os eventos do Letterboxd de um tópico Kafka, agrega
// estatísticas em tempo real e grava um snapshot em stats.json ao encerrar.
//
// Uso:
//
//	go run ./cmd/consumer
//	go run ./cmd/consumer --group analytics --out ./data/stats.json
//
// Configuração por flags ou variáveis de ambiente:
//
//	KAFKA_BROKER  (default localhost:9092)
//	KAFKA_TOPIC   (default letterboxd.events)
//	KAFKA_GROUP   (default letterboxd-analytics)
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/luquitros/letterboxd-pipeline/internal/events"
	"github.com/segmentio/kafka-go"
)

func main() {
	var (
		broker = flag.String("broker", env("KAFKA_BROKER", "localhost:9092"), "endereço do broker Kafka")
		topic  = flag.String("topic", env("KAFKA_TOPIC", "letterboxd.events"), "tópico de origem")
		group  = flag.String("group", env("KAFKA_GROUP", "letterboxd-analytics"), "consumer group")
		out    = flag.String("out", "./data/stats.json", "caminho do snapshot de estatísticas")
		every  = flag.Duration("report", 5*time.Second, "intervalo entre logs de estatísticas")
	)
	flag.Parse()

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{*broker},
		Topic:       *topic,
		GroupID:     *group,
		StartOffset: kafka.FirstOffset,
		MinBytes:    1,
		MaxBytes:    10e6,
	})
	defer r.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	stats := NewStats()
	ticker := time.NewTicker(*every)
	defer ticker.Stop()

	log.Printf("consumindo %q (group=%s) a partir de %s ...", *topic, *group, *broker)

	// Goroutine de relatório periódico.
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				stats.Log()
			}
		}
	}()

	for {
		m, err := r.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				break // encerramento solicitado
			}
			log.Printf("erro lendo mensagem: %v", err)
			continue
		}

		var ev events.FilmEvent
		if err := json.Unmarshal(m.Value, &ev); err != nil {
			log.Printf("evento inválido (offset %d): %v", m.Offset, err)
			continue
		}
		stats.Add(ev)
	}

	log.Printf("encerrando — gravando snapshot em %s", *out)
	stats.Log()
	if err := stats.Save(*out); err != nil {
		log.Printf("falha ao gravar %s: %v", *out, err)
	}
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
