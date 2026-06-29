// Package letterboxd lê os arquivos de export do Letterboxd (CSV) e os converte
// em eventos da pipeline.
//
// Formatos suportados (cabeçalhos do export oficial do Letterboxd):
//
//	watched.csv : Date, Name, Year, Letterboxd URI
//	ratings.csv : Date, Name, Year, Letterboxd URI, Rating
//	diary.csv   : Date, Name, Year, Letterboxd URI, Rating, Rewatch, Tags, Watched Date
//
// O parsing é feito por nome de coluna (não por posição), tolerando variações
// de ordem e colunas extras.
package letterboxd

import (
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/luquitros/letterboxd-pipeline/internal/events"
)

// ReadEvents lê um CSV de export do Letterboxd e devolve os eventos correspondentes.
//
// O tipo de evento é inferido pelas colunas presentes: se houver uma coluna
// "Rating" preenchida, gera um evento TypeRated; caso contrário, TypeWatched.
func ReadEvents(path, user string) ([]events.FilmEvent, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("abrindo %s: %w", path, err)
	}
	defer f.Close()
	return parse(f, user)
}

func parse(r io.Reader, user string) ([]events.FilmEvent, error) {
	cr := csv.NewReader(r)
	cr.FieldsPerRecord = -1 // tolera linhas com nº de campos variável

	header, err := cr.Read()
	if err != nil {
		return nil, fmt.Errorf("lendo cabeçalho: %w", err)
	}
	idx := indexHeader(header)

	col := func(row []string, name string) string {
		i, ok := idx[name]
		if !ok || i >= len(row) {
			return ""
		}
		return strings.TrimSpace(row[i])
	}

	var out []events.FilmEvent
	for {
		row, err := cr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("lendo linha: %w", err)
		}

		name := col(row, "name")
		if name == "" {
			continue
		}

		ev := events.FilmEvent{
			EventID:   newID(),
			User:      user,
			Film:      name,
			Year:      atoiSafe(col(row, "year")),
			URI:       col(row, "letterboxd uri"),
			ActedAt:   col(row, "date"),
			EmittedAt: time.Now().UTC(),
		}

		if rating, ok := parseRating(col(row, "rating")); ok {
			ev.Type = events.TypeRated
			ev.Rating = rating
		} else {
			ev.Type = events.TypeWatched
		}

		out = append(out, ev)
	}
	return out, nil
}

// indexHeader mapeia nome de coluna (lowercase) -> índice.
func indexHeader(header []string) map[string]int {
	idx := make(map[string]int, len(header))
	for i, h := range header {
		idx[strings.ToLower(strings.TrimSpace(h))] = i
	}
	return idx
}

func parseRating(s string) (float64, bool) {
	if s == "" {
		return 0, false
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || v <= 0 {
		return 0, false
	}
	return v, true
}

func atoiSafe(s string) int {
	v, _ := strconv.Atoi(s)
	return v
}

// newID gera um identificador curto e único o suficiente para um evento,
// sem dependências externas (timestamp em nanos + contador).
func newID() string {
	n := counter.Add(1)
	return fmt.Sprintf("%d-%d", time.Now().UnixNano(), n)
}
