// Command producer faz polling dos RSS feeds do Letterboxd e publica cada
// atividade nova (filme assistido/avaliado) como um evento JSON num tópico Kafka.
//
// Esta é a fonte de *streaming* da pipeline: o feed de cada usuário expõe as
// entradas recentes do diário e muda conforme novas atividades acontecem. O
// producer relê os feeds num intervalo e publica apenas o que ainda não viu
// (dedup pelo guid do RSS).
//
// Uso:
//
//	go run ./cmd/producer --users luquitros
//	go run ./cmd/producer --users luquitros,dave --interval 60s
//	go run ./cmd/producer --users dave --once     # uma passada e sai
//
// Configuração por flags ou variáveis de ambiente:
//
//	KAFKA_BROKER  (default localhost:9092)
//	KAFKA_TOPIC   (default letterboxd.events)
//	LB_USERS      (lista separada por vírgula; default luquitros)
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/luquitros/letterboxd-pipeline/internal/events"
	"github.com/luquitros/letterboxd-pipeline/internal/letterboxd"
	"github.com/segmentio/kafka-go"
)

func main() {
	var (
		broker   = flag.String("broker", env("KAFKA_BROKER", "localhost:9092"), "endereço do broker Kafka")
		topic    = flag.String("topic", env("KAFKA_TOPIC", "letterboxd.events"), "tópico de destino")
		usersCSV = flag.String("users", env("LB_USERS", "luquitros"), "usuários do Letterboxd separados por vírgula")
		interval = flag.Duration("interval", 60*time.Second, "intervalo entre polls dos feeds")
		once     = flag.Bool("once", false, "faz um único poll e encerra")
	)
	flag.Parse()

	users := splitUsers(*usersCSV)
	if len(users) == 0 {
		log.Fatal("informe ao menos um usuário em --users")
	}

	w := &kafka.Writer{
		Addr:                   kafka.TCP(*broker),
		Topic:                  *topic,
		Balancer:               &kafka.Hash{}, // particiona pela chave (URI do filme)
		AllowAutoTopicCreation: true,
		BatchTimeout:           50 * time.Millisecond,
	}
	defer w.Close()

	client := &http.Client{Timeout: 20 * time.Second}
	seen := make(map[string]bool) // guids já publicados (dedup em memória)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	log.Printf("monitorando %v a cada %s -> %q em %s", users, *interval, *topic, *broker)

	poll := func() {
		for _, user := range users {
			evs, err := letterboxd.FetchUser(ctx, client, user)
			if err != nil {
				log.Printf("poll %q: %v", user, err)
				continue
			}
			var published int
			for _, ev := range evs {
				if seen[ev.EventID] {
					continue // já publicado em ciclo anterior
				}
				if err := publish(ctx, w, ev); err != nil {
					log.Printf("publicando %q: %v", ev.Film, err)
					continue
				}
				seen[ev.EventID] = true
				published++
				log.Printf("→ %s: %s (%d) %s", user, ev.Film, ev.Year, badge(ev))
			}
			if published == 0 {
				log.Printf("poll %q: nenhuma atividade nova", user)
			}
		}
	}

	poll() // primeira passada (backfill do que estiver no feed)
	if *once {
		return
	}

	ticker := time.NewTicker(*interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			log.Print("encerrando producer")
			return
		case <-ticker.C:
			poll()
		}
	}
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

// badge resume o evento pra log (nota / rewatch / like).
func badge(ev events.FilmEvent) string {
	var b strings.Builder
	if ev.Type == events.TypeRated {
		b.WriteString(strings.Repeat("★", int(ev.Rating)))
		if ev.Rating-float64(int(ev.Rating)) >= 0.5 {
			b.WriteString("½")
		}
	} else {
		b.WriteString("(watched)")
	}
	if ev.Rewatch {
		b.WriteString(" ↻")
	}
	if ev.Liked {
		b.WriteString(" ♥")
	}
	return b.String()
}

func splitUsers(csv string) []string {
	var out []string
	for _, u := range strings.Split(csv, ",") {
		if u = strings.TrimSpace(u); u != "" {
			out = append(out, u)
		}
	}
	return out
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
