// Package events define o schema dos eventos que trafegam pela pipeline.
//
// Um evento representa uma ação de um usuário do Letterboxd sobre um filme:
// ter assistido ("watched") e/ou ter avaliado ("rated"). É o formato canônico
// publicado pelo producer e consumido pelo consumer via Kafka, serializado em JSON.
package events

import "time"

// Type identifica a natureza do evento.
type Type string

const (
	// TypeWatched indica que o usuário marcou o filme como assistido.
	TypeWatched Type = "watched"
	// TypeRated indica que o usuário atribuiu uma nota ao filme.
	TypeRated Type = "rated"
)

// FilmEvent é o evento canônico da pipeline.
//
// A chave Kafka usada na publicação é a URI do filme (ver Key), garantindo que
// todos os eventos de um mesmo filme caiam na mesma partição e sejam processados
// em ordem.
type FilmEvent struct {
	// EventID é um identificador único do evento (UUID-like).
	EventID string `json:"event_id"`
	// Type é "watched" ou "rated".
	Type Type `json:"type"`
	// User é o handle do usuário no Letterboxd (ex: "luquitros").
	User string `json:"user"`
	// Film é o título do filme.
	Film string `json:"film"`
	// Year é o ano de lançamento (0 se ausente).
	Year int `json:"year"`
	// URI é o link canônico do filme no Letterboxd.
	URI string `json:"uri"`
	// Rating é a nota de 0.5 a 5.0 (apenas para Type == TypeRated).
	Rating float64 `json:"rating,omitempty"`
	// ActedAt é a data em que a ação ocorreu no Letterboxd (watchedDate / Date do CSV).
	ActedAt string `json:"acted_at,omitempty"`
	// TMDBID é o id do filme no TMDB (vem do RSS; útil pra enriquecer downstream).
	TMDBID int `json:"tmdb_id,omitempty"`
	// Rewatch indica se foi um rewatch.
	Rewatch bool `json:"rewatch,omitempty"`
	// Liked indica se o usuário curtiu o filme (coração no Letterboxd).
	Liked bool `json:"liked,omitempty"`
	// EmittedAt é o instante em que o producer publicou o evento.
	EmittedAt time.Time `json:"emitted_at"`
}

// Key retorna a chave de particionamento Kafka do evento (a URI do filme,
// com fallback para o título quando a URI está vazia).
func (e FilmEvent) Key() string {
	if e.URI != "" {
		return e.URI
	}
	return e.Film
}
