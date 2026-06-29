package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"sort"
	"sync"

	"github.com/luquitros/letterboxd-pipeline/internal/events"
)

// Stats acumula métricas dos eventos consumidos. É seguro para uso concorrente
// (o relatório periódico roda em outra goroutine).
type Stats struct {
	mu sync.Mutex

	Total       int            `json:"total_events"`
	Watched     int            `json:"watched"`
	Rated       int            `json:"rated"`
	RatingSum   float64        `json:"-"`
	AvgRating   float64        `json:"avg_rating"`
	PerDecade   map[string]int `json:"films_per_decade"`
	RatingDist  map[string]int `json:"rating_distribution"`
	TopRated    []FilmRating   `json:"top_rated"`
	bestByFilm  map[string]FilmRating
}

// FilmRating é um filme com sua melhor nota observada.
type FilmRating struct {
	Film   string  `json:"film"`
	Year   int     `json:"year"`
	Rating float64 `json:"rating"`
}

// NewStats cria um acumulador vazio.
func NewStats() *Stats {
	return &Stats{
		PerDecade:  make(map[string]int),
		RatingDist: make(map[string]int),
		bestByFilm: make(map[string]FilmRating),
	}
}

// Add incorpora um evento às estatísticas.
func (s *Stats) Add(ev events.FilmEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.Total++
	if ev.Year > 0 {
		decade := fmt.Sprintf("%ds", (ev.Year/10)*10)
		s.PerDecade[decade]++
	}

	switch ev.Type {
	case events.TypeWatched:
		s.Watched++
	case events.TypeRated:
		s.Rated++
		s.RatingSum += ev.Rating
		s.AvgRating = s.RatingSum / float64(s.Rated)
		s.RatingDist[fmt.Sprintf("%.1f", ev.Rating)]++

		// Mantém a melhor nota por filme (chave = título+ano).
		key := fmt.Sprintf("%s (%d)", ev.Film, ev.Year)
		if cur, ok := s.bestByFilm[key]; !ok || ev.Rating > cur.Rating {
			s.bestByFilm[key] = FilmRating{Film: ev.Film, Year: ev.Year, Rating: ev.Rating}
		}
	}
}

// snapshot materializa o TopRated a partir de bestByFilm. Requer lock já adquirido.
func (s *Stats) snapshot() {
	films := make([]FilmRating, 0, len(s.bestByFilm))
	for _, f := range s.bestByFilm {
		films = append(films, f)
	}
	sort.Slice(films, func(i, j int) bool {
		if films[i].Rating != films[j].Rating {
			return films[i].Rating > films[j].Rating
		}
		return films[i].Film < films[j].Film
	})
	if len(films) > 10 {
		films = films[:10]
	}
	s.TopRated = films
}

// Log imprime um resumo no stdout.
func (s *Stats) Log() {
	s.mu.Lock()
	defer s.mu.Unlock()
	log.Printf("📊 total=%d | watched=%d | rated=%d | média=%.2f★ | filmes/década=%v",
		s.Total, s.Watched, s.Rated, s.AvgRating, s.PerDecade)
}

// Save grava o snapshot em JSON no caminho indicado.
func (s *Stats) Save(path string) error {
	s.mu.Lock()
	s.snapshot()
	data, err := json.MarshalIndent(s, "", "  ")
	s.mu.Unlock()
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}
