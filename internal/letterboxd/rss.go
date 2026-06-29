package letterboxd

import (
	"context"
	"encoding/xml"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/luquitros/letterboxd-pipeline/internal/events"
)

// browserUA é necessário porque o Letterboxd responde 403 a User-Agents de bots.
const browserUA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) letterboxd-pipeline/0.1"

// rssFeed/rssItem mapeiam o RSS do Letterboxd. O encoding/xml casa pelos nomes
// locais das tags, então os campos com namespace (letterboxd:, tmdb:) são lidos
// só pelo nome local (watchedDate, memberRating, movieId, ...).
type rssFeed struct {
	XMLName xml.Name  `xml:"rss"`
	Items   []rssItem `xml:"channel>item"`
}

type rssItem struct {
	Title       string `xml:"title"`
	Link        string `xml:"link"`
	GUID        string `xml:"guid"`
	PubDate     string `xml:"pubDate"`
	WatchedDate string `xml:"watchedDate"`
	Rewatch     string `xml:"rewatch"`
	FilmTitle   string `xml:"filmTitle"`
	FilmYear    int    `xml:"filmYear"`
	Rating      string `xml:"memberRating"`
	Liked       string `xml:"memberLike"`
	TMDBID      int    `xml:"movieId"`
}

// FetchUser busca o RSS de um usuário do Letterboxd e devolve os eventos do feed,
// em ordem cronológica (mais antigo primeiro).
//
// O feed expõe apenas as entradas mais recentes do diário (não o histórico
// completo) — é justamente o que faz dele uma fonte de streaming.
func FetchUser(ctx context.Context, client *http.Client, user string) ([]events.FilmEvent, error) {
	url := fmt.Sprintf("https://letterboxd.com/%s/rss/", user)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", browserUA)

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("buscando RSS de %q: %w", user, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("RSS de %q retornou HTTP %d", user, resp.StatusCode)
	}

	var feed rssFeed
	if err := xml.NewDecoder(resp.Body).Decode(&feed); err != nil {
		return nil, fmt.Errorf("decodificando RSS de %q: %w", user, err)
	}

	// O feed vem do mais novo pro mais antigo; invertemos pra emitir em ordem.
	out := make([]events.FilmEvent, 0, len(feed.Items))
	for i := len(feed.Items) - 1; i >= 0; i-- {
		if ev, ok := itemToEvent(feed.Items[i], user); ok {
			out = append(out, ev)
		}
	}
	return out, nil
}

// itemToEvent converte um <item> do RSS num FilmEvent. Retorna ok=false para
// entradas que não são filmes (ex: listas, que não têm filmTitle).
func itemToEvent(it rssItem, user string) (events.FilmEvent, bool) {
	if it.FilmTitle == "" {
		return events.FilmEvent{}, false
	}

	ev := events.FilmEvent{
		EventID:   it.GUID, // único e estável -> idempotência/dedup
		User:      user,
		Film:      it.FilmTitle,
		Year:      it.FilmYear,
		URI:       it.Link,
		ActedAt:   it.WatchedDate,
		TMDBID:    it.TMDBID,
		Rewatch:   strings.EqualFold(it.Rewatch, "yes"),
		Liked:     strings.EqualFold(it.Liked, "yes"),
		EmittedAt: time.Now().UTC(),
	}

	if r, err := strconv.ParseFloat(it.Rating, 64); err == nil && r > 0 {
		ev.Type = events.TypeRated
		ev.Rating = r
	} else {
		ev.Type = events.TypeWatched
	}
	return ev, true
}
