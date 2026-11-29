package bridge

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	directives "github.com/freequasar/quasar-go-genproto/proto/alice/protos/api/alicekit/directives"
	response "github.com/freequasar/quasar-go-genproto/proto/alice/protos/api/alicekit/events/alice_response"
	"github.com/coder/websocket"
	"google.golang.org/protobuf/types/known/structpb"

	"quasarbridge/internal/sound"
)

const (
	defaultSoundCloudBase      = "https://soundcloud.com"
	defaultSoundCloudAPIBase   = "https://api-v2.soundcloud.com"
	defaultSoundCloudCachePath = "/data/quasar-bridge/soundcloud_client_id"
	defaultSoundCloudTimeoutMS = 10000
	soundCloudAudioPrefix      = "/sc-audio/"
	soundCloudMaxMetaBytes     = 8 << 20
	soundCloudTrackCacheTTL    = 10 * time.Minute
)

var (
	scScriptRe    = regexp.MustCompile(`https://a-v2\.sndcdn\.com/assets/[0-9a-zA-Z_.-]+\.js`)
	scClientIDRe  = regexp.MustCompile(`client_id\s*:\s*"([a-zA-Z0-9]{20,48})"`)
	scExtMapURIRe = regexp.MustCompile(`URI="([^"]+)"`)
)

// SoundCloudConfig controls optional SoundCloud fallback and voice search playback.
type SoundCloudConfig struct {
	Disabled         bool   `json:"disabled,omitempty"`
	ClientID         string `json:"client_id,omitempty"`
	CachePath        string `json:"cache_path,omitempty"`
	RequestTimeoutMS int    `json:"request_timeout_ms,omitempty"`
}

// Defaults populates zero-value fields safely.
func (c *SoundCloudConfig) Defaults() {
	if strings.TrimSpace(c.CachePath) == "" {
		c.CachePath = defaultSoundCloudCachePath
	}
	if c.RequestTimeoutMS <= 0 {
		c.RequestTimeoutMS = defaultSoundCloudTimeoutMS
	}
}

// Validate verifies SoundCloud configuration bounds.
func (c SoundCloudConfig) Validate() error {
	if c.Disabled {
		return nil
	}
	if c.RequestTimeoutMS < 0 || c.RequestTimeoutMS > 120000 {
		return errors.New("soundcloud.request_timeout_ms must be between 0 and 120000")
	}
	return nil
}

// SoundCloudTrack represents one playable SoundCloud search hit.
type SoundCloudTrack struct {
	ID            string
	Title         string
	Artist        string
	DurationMS    int64
	PlaybackCount int64
	ArtworkURL    string
	Auth          string
	Transcodings  []scTranscoding
	Score         int
	MatchTokens   int
	cachedAt      time.Time
}

// DisplayTitle formats artist and track title cleanly.
func (t SoundCloudTrack) DisplayTitle() string {
	switch {
	case t.Artist != "" && t.Title != "":
		return t.Artist + " — " + t.Title
	case t.Title != "":
		return t.Title
	case t.Artist != "":
		return t.Artist
	default:
		return "SoundCloud " + t.ID
	}
}

// PreferredExt picks ".mp3" when a progressive MP3 stream exists, otherwise ".m4a" for fMP4.
func (t SoundCloudTrack) PreferredExt() string {
	for _, tc := range t.Transcodings {
		if !tc.Snipped && tc.Protocol == "progressive" && strings.Contains(tc.MimeType, "audio/mpeg") {
			return ".mp3"
		}
	}
	for _, tc := range t.Transcodings {
		if !tc.Snipped && strings.Contains(tc.MimeType, "audio/mp4") {
			return ".m4a"
		}
	}
	return ".m4a"
}

type scTranscoding struct {
	URL      string
	Protocol string
	MimeType string
	Snipped  bool
}

type scResolvedStream struct {
	ContentType string
	DirectURL   string
	InitURL     string
	Segments    []string
}

// SoundCloudClient searches SoundCloud and proxies progressive MP3 / fMP4 HLS streams via HTTP.
type SoundCloudClient struct {
	cfg     SoundCloudConfig
	webBase string
	apiBase string
	meta    *http.Client
	stream  *http.Client

	mu       sync.RWMutex
	clientID string
	tracks   map[string]SoundCloudTrack

	refreshMu sync.Mutex
}

// NewSoundCloudClient builds a SoundCloudClient with public web client_id auto-discovery.
func NewSoundCloudClient(cfg SoundCloudConfig) *SoundCloudClient {
	cfg.Defaults()
	timeout := time.Duration(cfg.RequestTimeoutMS) * time.Millisecond
	sc := &SoundCloudClient{
		cfg:      cfg,
		webBase:  defaultSoundCloudBase,
		apiBase:  defaultSoundCloudAPIBase,
		meta:     &http.Client{Timeout: timeout},
		stream:   &http.Client{Timeout: 0},
		clientID: strings.TrimSpace(cfg.ClientID),
		tracks:   map[string]SoundCloudTrack{},
	}
	if sc.clientID == "" && cfg.CachePath != "" {
		if raw, err := os.ReadFile(cfg.CachePath); err == nil {
			if cid := strings.TrimSpace(string(raw)); len(cid) >= 20 && len(cid) <= 64 {
				sc.clientID = cid
			}
		}
	}
	return sc
}

// Disabled reports whether SoundCloud fallback/search is turned off.
func (s *SoundCloudClient) Disabled() bool {
	return s == nil || s.cfg.Disabled
}

// Warm pre-fetches a public client_id asynchronously on startup so first voice query is fast.
func (s *SoundCloudClient) Warm(ctx context.Context) {
	if s.Disabled() {
		return
	}
	go func() {
		warmCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		if _, err := s.ensureClientID(warmCtx, false); err != nil && warmCtx.Err() == nil {
			slog.Warn("soundcloud_client_id_warm_failed", "error", err)
		}
	}()
}

func (s *SoundCloudClient) ensureClientID(ctx context.Context, forceRefresh bool) (string, error) {
	if s.Disabled() {
		return "", errors.New("soundcloud disabled")
	}
	if !forceRefresh {
		s.mu.RLock()
		cid := s.clientID
		s.mu.RUnlock()
		if cid != "" {
			return cid, nil
		}
	}
	s.refreshMu.Lock()
	defer s.refreshMu.Unlock()
	if !forceRefresh {
		s.mu.RLock()
		cid := s.clientID
		s.mu.RUnlock()
		if cid != "" {
			return cid, nil
		}
	}
	if strings.TrimSpace(s.cfg.ClientID) != "" && !forceRefresh {
		s.mu.Lock()
		s.clientID = strings.TrimSpace(s.cfg.ClientID)
		s.mu.Unlock()
		return s.clientID, nil
	}

	cid, err := s.scrapeClientID(ctx)
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	s.clientID = cid
	s.mu.Unlock()
	s.saveClientIDCache(cid)
	slog.Info("soundcloud_client_id_ready", "len", len(cid))
	return cid, nil
}

func (s *SoundCloudClient) saveClientIDCache(cid string) {
	path := strings.TrimSpace(s.cfg.CachePath)
	if path == "" || cid == "" {
		return
	}
	dir := filepath.Dir(path)
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		return
	}
	_ = os.WriteFile(path, []byte(cid+"\n"), 0o600)
}

func (s *SoundCloudClient) scrapeClientID(ctx context.Context) (string, error) {
	htmlBytes, code, err := s.httpGetBytes(ctx, s.webBase)
	if err != nil {
		return "", err
	}
	if code != http.StatusOK {
		return "", fmt.Errorf("soundcloud home HTTP %d", code)
	}
	scripts := scScriptRe.FindAllString(string(htmlBytes), -1)
	if len(scripts) == 0 {
		return "", errors.New("no SoundCloud JS bundle URLs found")
	}
	// SoundCloud consistently embeds client_id in one of the last loaded bundles.
	for i := len(scripts) - 1; i >= 0; i-- {
		jsBytes, jsCode, err := s.httpGetBytes(ctx, scripts[i])
		if err != nil || jsCode != http.StatusOK {
			continue
		}
		if m := scClientIDRe.FindSubmatch(jsBytes); len(m) == 2 {
			return string(m[1]), nil
		}
	}
	return "", errors.New("SoundCloud client_id not found in JS bundles")
}

func (s *SoundCloudClient) httpGetBytes(ctx context.Context, rawURL string) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
	resp, err := s.meta.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, soundCloudMaxMetaBytes))
	return body, resp.StatusCode, err
}

// --- Search ---

type scSearchResponse struct {
	Collection []scAPITrack `json:"collection"`
}

type scAPITrack struct {
	ID                 int64  `json:"id"`
	Title              string `json:"title"`
	Duration           int64  `json:"duration"`
	PlaybackCount      int64  `json:"playback_count"`
	TrackAuthorization string `json:"track_authorization"`
	ArtworkURL         string `json:"artwork_url"`
	User               struct {
		Username string `json:"username"`
	} `json:"user"`
	PublisherMetadata *struct {
		Artist string `json:"artist"`
	} `json:"publisher_metadata"`
	Media struct {
		Transcodings []struct {
			URL     string `json:"url"`
			Snipped bool   `json:"snipped"`
			Format  struct {
				Protocol string `json:"protocol"`
				MimeType string `json:"mime_type"`
			} `json:"format"`
		} `json:"transcodings"`
	} `json:"media"`
}

// Search queries SoundCloud for tracks matching voiceQuery and returns ranked playable results.
func (s *SoundCloudClient) Search(ctx context.Context, voiceQuery string) ([]SoundCloudTrack, error) {
	if s.Disabled() {
		return nil, errors.New("soundcloud disabled")
	}
	cleanQuery := stripSoundCloudQueryPrefixes(voiceQuery)
	if cleanQuery == "" {
		return nil, errors.New("empty music query")
	}
	qTokens := significantTokens(strings.Fields(cleanQuery))
	if len(qTokens) == 0 {
		return nil, errors.New("empty music query tokens")
	}

	raw, err := s.fetchSearchJSON(ctx, cleanQuery)
	if err != nil {
		return nil, err
	}
	var parsed scSearchResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, err
	}

	wantsVariant := queryWantsVariant(cleanQuery)
	var ranked []SoundCloudTrack
	for _, item := range parsed.Collection {
		if item.ID == 0 || len(item.Media.Transcodings) == 0 {
			continue
		}
		var transcodings []scTranscoding
		hasFullStream := false
		for _, tc := range item.Media.Transcodings {
			if tc.URL == "" {
				continue
			}
			if !tc.Snipped && (tc.Format.Protocol == "progressive" || tc.Format.Protocol == "hls") {
				hasFullStream = true
			}
			transcodings = append(transcodings, scTranscoding{
				URL:      tc.URL,
				Protocol: tc.Format.Protocol,
				MimeType: tc.Format.MimeType,
				Snipped:  tc.Snipped,
			})
		}
		if !hasFullStream || item.Duration < 25000 {
			continue
		}
		artist := strings.TrimSpace(item.User.Username)
		if item.PublisherMetadata != nil && strings.TrimSpace(item.PublisherMetadata.Artist) != "" {
			artist = strings.TrimSpace(item.PublisherMetadata.Artist)
		}
		tr := SoundCloudTrack{
			ID:            strconv.FormatInt(item.ID, 10),
			Title:         strings.TrimSpace(item.Title),
			Artist:        artist,
			DurationMS:    item.Duration,
			PlaybackCount: item.PlaybackCount,
			ArtworkURL:    strings.TrimSpace(item.ArtworkURL),
			Auth:          item.TrackAuthorization,
			Transcodings:  transcodings,
			cachedAt:      time.Now(),
		}
		score, matchCount := scoreSoundCloudCandidate(cleanQuery, qTokens, tr, wantsVariant)
		if score <= 0 {
			continue
		}
		tr.Score = score
		tr.MatchTokens = matchCount
		ranked = append(ranked, tr)
	}
	slices.SortFunc(ranked, func(a, b SoundCloudTrack) int {
		if a.Score != b.Score {
			if a.Score > b.Score {
				return -1
			}
			return 1
		}
		if a.PlaybackCount != b.PlaybackCount {
			if a.PlaybackCount > b.PlaybackCount {
				return -1
			}
			return 1
		}
		return 0
	})
	if len(ranked) > 10 {
		ranked = ranked[:10]
	}

	s.mu.Lock()
	for _, tr := range ranked {
		s.tracks[tr.ID] = tr
	}
	s.mu.Unlock()
	return ranked, nil
}

func (s *SoundCloudClient) fetchSearchJSON(ctx context.Context, cleanQuery string) ([]byte, error) {
	cid, err := s.ensureClientID(ctx, false)
	if err != nil {
		return nil, err
	}
	for attempt := 0; attempt < 2; attempt++ {
		u := fmt.Sprintf("%s/search/tracks?q=%s&client_id=%s&limit=10",
			strings.TrimRight(s.apiBase, "/"), url.QueryEscape(cleanQuery), url.QueryEscape(cid))
		body, code, err := s.httpGetBytes(ctx, u)
		if err != nil {
			return nil, err
		}
		if code == http.StatusOK {
			return body, nil
		}
		if (code == http.StatusUnauthorized || code == http.StatusForbidden) && attempt == 0 {
			cid, err = s.ensureClientID(ctx, true)
			if err != nil {
				return nil, err
			}
			continue
		}
		return nil, fmt.Errorf("soundcloud search HTTP %d", code)
	}
	return nil, errors.New("soundcloud search failed")
}

func stripSoundCloudQueryPrefixes(raw string) string {
	clean, _ := stripMusicQueryPrefixes(raw)
	if clean == "" {
		return ""
	}
	words := strings.Fields(clean)
	scNoise := map[string]bool{
		"на": true, "в": true, "через": true, "из": true, "с": true,
		"саундклауд": true, "саундклауде": true, "саундклауда": true, "саунд": true, "клауд": true, "soundcloud": true,
	}
	var kept []string
	for _, w := range words {
		if scNoise[w] {
			continue
		}
		kept = append(kept, w)
	}
	return strings.Join(kept, " ")
}

func queryWantsVariant(cleanQuery string) bool {
	for _, kw := range []string{"remix", "ремикс", "cover", "кавер", "mashup", "мэшап", "slowed", "nightcore", "live", "концерт", "минус", "karaoke", "караоке", "bass"} {
		if strings.Contains(cleanQuery, kw) {
			return true
		}
	}
	return false
}

func scoreSoundCloudCandidate(cleanQuery string, qTokens []string, tr SoundCloudTrack, wantsVariant bool) (int, int) {
	candNorm := normFkCensorText(tr.Artist + " " + tr.Title)
	titleNorm := normFkCensorText(tr.Title)
	if candNorm == "" {
		return 0, 0
	}
	candWords := strings.Fields(candNorm)
	titleWords := strings.Fields(titleNorm)
	matched, titleMatched := countTranslitMatches(qTokens, candWords, titleWords)
	if matched == 0 || titleMatched == 0 {
		return 0, matched
	}
	if len(qTokens) == 1 {
		if len([]rune(qTokens[0])) < 3 {
			return 0, matched
		}
	} else if matched*5 < len(qTokens)*3 {
		return 0, matched
	}

	score := matched * 100 / len(qTokens)
	score += titleMatched * 25
	if titleNorm != "" && strings.Contains(cleanQuery, titleNorm) {
		score += 40
	}
	if !wantsVariant {
		for _, bad := range []string{"remix", "ремикс", "mashup", "мэшап", "mash", "cover", "кавер", "slowed", "reverb", "nightcore", "8d", "speed up", "sped up", "караоке", "karaoke", "минус", "bassboost"} {
			if strings.Contains(candNorm, bad) {
				score -= 45
				break
			}
		}
	}
	if tr.DurationMS >= 60000 {
		score += 10
	}
	return score, matched
}

func countTranslitMatches(qTokens, candWords, titleWords []string) (allMatched int, titleMatched int) {
	for _, qt := range qTokens {
		qAlt := translitRuToLat(qt)
		if matchesWordsPair(qt, qAlt, titleWords) {
			titleMatched++
			allMatched++
			continue
		}
		if matchesWordsPair(qt, qAlt, candWords) {
			allMatched++
		}
	}
	return allMatched, titleMatched
}

func matchesWordsPair(qt, qAlt string, words []string) bool {
	for _, w := range words {
		wAlt := translitRuToLat(w)
		if w == qt || w == qAlt || wAlt == qt || wAlt == qAlt {
			return true
		}
		if len([]rune(qt)) >= 4 && len([]rune(w)) >= 4 {
			if strings.HasPrefix(w, qt) || strings.HasPrefix(qt, w) ||
				(qAlt != "" && wAlt != "" && (strings.HasPrefix(wAlt, qAlt) || strings.HasPrefix(qAlt, wAlt))) {
				return true
			}
		}
	}
	return false
}

var ruToLatReplacer = strings.NewReplacer(
	"а", "a", "б", "b", "в", "v", "г", "g", "д", "d", "е", "e", "ё", "e",
	"ж", "zh", "з", "z", "и", "i", "й", "y", "к", "k", "л", "l", "м", "m",
	"н", "n", "о", "o", "п", "p", "р", "r", "с", "s", "т", "t", "у", "u",
	"ф", "f", "х", "h", "ц", "ts", "ч", "ch", "ш", "sh", "щ", "sch",
	"ъ", "", "ы", "y", "ь", "", "э", "e", "ю", "yu", "я", "ya",
)

func translitRuToLat(s string) string {
	// Normalize common Latin alias pairs as well (e.g. c -> ts/k equivalence handles "centr" vs "центр").
	r := ruToLatReplacer.Replace(strings.ToLower(s))
	r = strings.ReplaceAll(r, "tsentr", "centr")
	r = strings.ReplaceAll(r, "lyumen", "lumen")
	return r
}

// --- Stream Resolution & HTTP Proxy (/sc-audio/) ---

func (s *SoundCloudClient) fetchTrackByID(ctx context.Context, trackID string) (SoundCloudTrack, error) {
	s.mu.RLock()
	cached, ok := s.tracks[trackID]
	s.mu.RUnlock()
	if ok && time.Since(cached.cachedAt) < soundCloudTrackCacheTTL && len(cached.Transcodings) > 0 {
		return cached, nil
	}

	cid, err := s.ensureClientID(ctx, false)
	if err != nil {
		return SoundCloudTrack{}, err
	}
	u := fmt.Sprintf("%s/tracks/%s?client_id=%s", strings.TrimRight(s.apiBase, "/"), url.PathEscape(trackID), url.QueryEscape(cid))
	body, code, err := s.httpGetBytes(ctx, u)
	if err != nil {
		return SoundCloudTrack{}, err
	}
	if code == http.StatusUnauthorized || code == http.StatusForbidden {
		cid, err = s.ensureClientID(ctx, true)
		if err != nil {
			return SoundCloudTrack{}, err
		}
		u = fmt.Sprintf("%s/tracks/%s?client_id=%s", strings.TrimRight(s.apiBase, "/"), url.PathEscape(trackID), url.QueryEscape(cid))
		body, code, err = s.httpGetBytes(ctx, u)
		if err != nil {
			return SoundCloudTrack{}, err
		}
	}
	if code != http.StatusOK {
		return SoundCloudTrack{}, fmt.Errorf("soundcloud track HTTP %d", code)
	}
	var item scAPITrack
	if err := json.Unmarshal(body, &item); err != nil {
		return SoundCloudTrack{}, err
	}
	var transcodings []scTranscoding
	for _, tc := range item.Media.Transcodings {
		if tc.URL == "" {
			continue
		}
		transcodings = append(transcodings, scTranscoding{
			URL:      tc.URL,
			Protocol: tc.Format.Protocol,
			MimeType: tc.Format.MimeType,
			Snipped:  tc.Snipped,
		})
	}
	artist := strings.TrimSpace(item.User.Username)
	if item.PublisherMetadata != nil && strings.TrimSpace(item.PublisherMetadata.Artist) != "" {
		artist = strings.TrimSpace(item.PublisherMetadata.Artist)
	}
	tr := SoundCloudTrack{
		ID:            strconv.FormatInt(item.ID, 10),
		Title:         strings.TrimSpace(item.Title),
		Artist:        artist,
		DurationMS:    item.Duration,
		PlaybackCount: item.PlaybackCount,
		ArtworkURL:    strings.TrimSpace(item.ArtworkURL),
		Auth:          item.TrackAuthorization,
		Transcodings:  transcodings,
		cachedAt:      time.Now(),
	}
	s.mu.Lock()
	s.tracks[trackID] = tr
	s.mu.Unlock()
	return tr, nil
}

func (s *SoundCloudClient) resolveStream(ctx context.Context, trackID string) (*scResolvedStream, error) {
	tr, err := s.fetchTrackByID(ctx, trackID)
	if err != nil {
		return nil, err
	}
	cid, err := s.ensureClientID(ctx, false)
	if err != nil {
		return nil, err
	}
	ordered := orderTranscodings(tr.Transcodings)
	for _, tc := range ordered {
		mediaURL := tc.URL
		sep := "?"
		if strings.Contains(mediaURL, "?") {
			sep = "&"
		}
		mediaURL += sep + "client_id=" + url.QueryEscape(cid)
		if tr.Auth != "" {
			mediaURL += "&track_authorization=" + url.QueryEscape(tr.Auth)
		}
		raw, code, err := s.httpGetBytes(ctx, mediaURL)
		if err != nil || code != http.StatusOK {
			continue
		}
		var resolved struct {
			URL string `json:"url"`
		}
		if json.Unmarshal(raw, &resolved) != nil || resolved.URL == "" {
			continue
		}
		if tc.Protocol == "progressive" {
			return &scResolvedStream{
				ContentType: "audio/mpeg",
				DirectURL:   resolved.URL,
			}, nil
		}
		if tc.Protocol == "hls" && strings.Contains(tc.MimeType, "audio/mp4") {
			plBytes, plCode, err := s.httpGetBytes(ctx, resolved.URL)
			if err != nil || plCode != http.StatusOK {
				continue
			}
			initURL, segs := parseSoundCloudFMP4Playlist(resolved.URL, string(plBytes))
			if initURL != "" && len(segs) > 0 {
				return &scResolvedStream{
					ContentType: "audio/mp4",
					InitURL:     initURL,
					Segments:    segs,
				}, nil
			}
		}
	}
	return nil, errors.New("no playable SoundCloud transcoding resolved")
}

func orderTranscodings(in []scTranscoding) []scTranscoding {
	var progMP3, hlsMP4, others []scTranscoding
	for _, tc := range in {
		if tc.Snipped {
			continue
		}
		switch {
		case tc.Protocol == "progressive" && strings.Contains(tc.MimeType, "audio/mpeg"):
			progMP3 = append(progMP3, tc)
		case tc.Protocol == "hls" && strings.Contains(tc.MimeType, "audio/mp4"):
			hlsMP4 = append(hlsMP4, tc)
		default:
			others = append(others, tc)
		}
	}
	out := append(progMP3, hlsMP4...)
	return append(out, others...)
}

func parseSoundCloudFMP4Playlist(basePlaylistURL, body string) (string, []string) {
	base, _ := url.Parse(basePlaylistURL)
	resolveRef := func(ref string) string {
		ref = strings.TrimSpace(ref)
		if ref == "" {
			return ""
		}
		if base == nil {
			return ref
		}
		u, err := base.Parse(ref)
		if err != nil {
			return ref
		}
		return u.String()
	}

	var initURL string
	var segments []string
	scanner := bufio.NewScanner(strings.NewReader(body))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "#EXT-X-MAP:") {
			if m := scExtMapURIRe.FindStringSubmatch(line); len(m) == 2 {
				initURL = resolveRef(m[1])
			}
			continue
		}
		if strings.HasPrefix(line, "#") {
			continue
		}
		segments = append(segments, resolveRef(line))
	}
	return initURL, segments
}

// LocalTrackURL builds the station-reachable HTTP proxy URL for a SoundCloud track.
func (s *SoundCloudClient) LocalTrackURL(baseURL string, tr SoundCloudTrack) string {
	return strings.TrimRight(strings.TrimSpace(baseURL), "/") + soundCloudAudioPrefix + url.PathEscape(tr.ID) + tr.PreferredExt()
}

// ServeHTTP streams SoundCloud audio cleanly to Station Max (progressive MP3 or fMP4 segment stream).
func (s *SoundCloudClient) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.Disabled() {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	rawID, ok := strings.CutPrefix(r.URL.Path, soundCloudAudioPrefix)
	if !ok || rawID == "" || strings.Contains(rawID, "/") {
		http.NotFound(w, r)
		return
	}
	trackID := stripAudioExtension(rawID)
	stream, err := s.resolveStream(r.Context(), trackID)
	if err != nil {
		slog.Warn("soundcloud_stream_resolve_failed", "track_id", trackID, "error", err)
		http.Error(w, "soundcloud stream unavailable", http.StatusBadGateway)
		return
	}

	if stream.DirectURL != "" {
		s.proxyProgressive(w, r, stream)
		return
	}
	s.proxyFMP4Segments(w, r, stream)
}

func (s *SoundCloudClient) proxyProgressive(w http.ResponseWriter, r *http.Request, st *scResolvedStream) {
	upReq, err := http.NewRequestWithContext(r.Context(), r.Method, st.DirectURL, nil)
	if err != nil {
		http.Error(w, "invalid upstream stream URL", http.StatusBadGateway)
		return
	}
	if rng := r.Header.Get("Range"); rng != "" {
		upReq.Header.Set("Range", rng)
	}
	resp, err := s.stream.Do(upReq)
	if err != nil {
		http.Error(w, "upstream stream failed", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	for _, hdr := range []string{"Content-Length", "Content-Range", "Accept-Ranges"} {
		if val := resp.Header.Get(hdr); val != "" {
			w.Header().Set(hdr, val)
		}
	}
	w.Header().Set("Content-Type", st.ContentType)
	w.WriteHeader(resp.StatusCode)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = io.Copy(w, resp.Body)
}

func (s *SoundCloudClient) proxyFMP4Segments(w http.ResponseWriter, r *http.Request, st *scResolvedStream) {
	w.Header().Set("Content-Type", st.ContentType)
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Accept-Ranges", "none")
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	flusher, _ := w.(http.Flusher)
	urls := make([]string, 0, 1+len(st.Segments))
	urls = append(urls, st.InitURL)
	urls = append(urls, st.Segments...)
	buf := make([]byte, 32<<10)
	for i, segURL := range urls {
		if r.Context().Err() != nil {
			return
		}
		segReq, err := http.NewRequestWithContext(r.Context(), http.MethodGet, segURL, nil)
		if err != nil {
			return
		}
		segResp, err := s.stream.Do(segReq)
		if err != nil {
			return
		}
		if segResp.StatusCode != http.StatusOK {
			segResp.Body.Close()
			return
		}
		_, copyErr := io.CopyBuffer(w, segResp.Body, buf)
		segResp.Body.Close()
		if copyErr != nil {
			return
		}
		if flusher != nil && i <= 2 {
			flusher.Flush()
		}
	}
}

// MakeAudioPlayDirective builds a native audio_play client_action directive for SoundCloud playback.
func (s *SoundCloudClient) MakeAudioPlayDirective(tr SoundCloudTrack, streamID, baseURL string) (*directives.TDirective, error) {
	if streamID == "" {
		streamID = newID()
	}
	localURL := s.LocalTrackURL(baseURL, tr)
	meta := map[string]any{"title": tr.Title}
	if tr.Artist != "" {
		meta["subtitle"] = tr.Artist
	}
	if tr.ArtworkURL != "" {
		meta["art_image_url"] = tr.ArtworkURL
	}
	payload, err := structpb.NewStruct(map[string]any{
		"stream": map[string]any{
			"id":        streamID,
			"url":       localURL,
			"format":    fkCensorAudioFormatMP3,
			"type":      "Track",
			"offset_ms": 0,
		},
		"metadata":    meta,
		"screen_type": "Default",
		"set_pause":   false,
	})
	if err != nil {
		return nil, err
	}
	return &directives.TDirective{
		Type:          "client_action",
		Name:          "audio_play",
		AnalyticsType: "audio_play",
		IsLedSilent:   true,
		PayloadType:   &directives.TDirective_Payload{Payload: payload},
	}, nil
}

// --- Explicit trigger, Refusal / open_search, and Mismatch Detection ---

func isExplicitSoundCloudRequest(query string) bool {
	low := normFkCensorText(query)
	if !isMusicVoiceRequest(query) {
		return false
	}
	for _, marker := range []string{"саундклауд", "саунд клауд", "soundcloud"} {
		if strings.Contains(low, marker) {
			return true
		}
	}
	return false
}

func isMusicOpenSearchFallbackResponse(r *response.TAliceResponseProto) bool {
	if r == nil || r.GetResponse() == nil {
		return false
	}
	hasOpenSearch := false
	for _, d := range r.GetResponse().GetDirectives() {
		if d == nil {
			continue
		}
		switch d.GetName() {
		case "open_search":
			hasOpenSearch = true
		case "screen_on", "tts_play_placeholder":
		default:
			return false
		}
	}
	return hasOpenSearch
}

// audioPlayQueryScore compares query tokens against Yandex's returned audio_play metadata.
// Returns (shouldConsiderMismatch, yandexTitleMatches, totalQueryTokens, yandexDisplayTitle).
func audioPlayQueryMismatchCheck(userQuery string, r *response.TAliceResponseProto) (bool, int, int, string) {
	if r == nil || r.GetResponse() == nil || !isMusicVoiceRequest(userQuery) {
		return false, 0, 0, ""
	}
	clean, _ := stripMusicQueryPrefixes(userQuery)
	if isGenericMusicQuery(clean) {
		return false, 0, 0, ""
	}
	qTokens := significantTokens(strings.Fields(clean))
	if len(qTokens) < 2 && (len(qTokens) == 0 || len([]rune(qTokens[0])) < 4) {
		return false, 0, 0, ""
	}
	for _, d := range r.GetResponse().GetDirectives() {
		if !isAudioPlayDirective(d) {
			continue
		}
		payload, _, ok := readDirectivePayloadMap(d)
		if !ok {
			continue
		}
		metaMap, _ := payload["metadata"].(map[string]any)
		title, _ := metaMap["title"].(string)
		subtitle, _ := metaMap["subtitle"].(string)
		if strings.TrimSpace(title) == "" {
			continue
		}
		titleNorm := normFkCensorText(title)
		fullNorm := normFkCensorText(subtitle + " " + title)
		if fullNorm == "" {
			continue
		}
		allMatched, titleMatched := countTranslitMatches(qTokens, strings.Fields(fullNorm), strings.Fields(titleNorm))
		// If Yandex matched the title (or every query token), do not substitute.
		if titleMatched > 0 && allMatched == len(qTokens) {
			return false, titleMatched, len(qTokens), subtitle + " — " + title
		}
		if titleMatched == 0 || allMatched*2 < len(qTokens) {
			return true, allMatched, len(qTokens), subtitle + " — " + title
		}
		return false, allMatched, len(qTokens), subtitle + " — " + title
	}
	return false, 0, 0, ""
}

func isGenericMusicQuery(clean string) bool {
	if clean == "" {
		return true
	}
	generic := map[string]bool{
		"музыку": true, "музыка": true, "мою волну": true, "волна": true, "волну": true,
		"подборку": true, "подборка": true, "плейлист": true, "радио": true, "что нибудь": true,
		"что нибудь хорошее": true, "хиты": true, "новинки": true, "чарт": true, "рок": true, "рэп": true, "поп": true,
	}
	return generic[clean]
}

func (n *Native) startSoundCloudPlayback(p *nativeRequest, tracks []SoundCloudTrack, baseURL, reason string) {
	n.mu.Lock()
	if p.canceled || p.ctx.Err() != nil {
		n.mu.Unlock()
		return
	}
	p.local = true
	if p.detector != nil {
		p.isWhisper = p.detector.IsWhisper()
	}
	if n.OnRoute != nil {
		n.OnRoute(p.id, "soundcloud")
	}
	first := tracks[0]
	streamID := newID()
	var queue []playableQueueItem
	for _, tr := range tracks {
		queue = append(queue, playableQueueItem{
			URL:      n.SoundCloud.LocalTrackURL(baseURL, tr),
			Title:    tr.Title,
			Subtitle: tr.Artist,
			Artwork:  tr.ArtworkURL,
			Format:   fkCensorAudioFormatMP3,
		})
	}
	n.audioQueue = queue
	n.audioQueueIndex = 0
	n.audioQueueStreamID = streamID
	n.mu.Unlock()

	dir, err := n.SoundCloud.MakeAudioPlayDirective(first, streamID, baseURL)
	if err != nil {
		n.discardSound(p)
		_ = n.sendCancel(p.ctx, p.id)
		_ = n.reply(p, "Не получилось запустить трек с SoundCloud.")
		return
	}
	req := sound.Request{
		URL:      n.SoundCloud.LocalTrackURL(baseURL, first),
		StreamID: streamID,
		Title:    first.DisplayTitle(),
	}
	n.mu.Lock()
	if p.canceled || p.ctx.Err() != nil || n.requests[p.id] != p || p.soundSealed {
		n.mu.Unlock()
		return
	}
	p.soundRequest = &req
	p.soundDirective = dir
	n.mu.Unlock()

	_ = n.sendCancel(p.ctx, p.id)
	if err := n.reply(p, ""); err != nil {
		slog.Warn("native_reply_failed", "request", requestTag(p.id))
	}
	slog.Info("soundcloud_playback", "request", requestTag(p.id), "reason", reason, "track_id", first.ID, "title", first.DisplayTitle(), "queue_len", len(tracks))
}

func (n *Native) maybePlaySoundCloudExplicit(p *nativeRequest, text string) bool {
	if n == nil || n.SoundCloud == nil || n.SoundCloud.Disabled() || !isExplicitSoundCloudRequest(text) {
		return false
	}
	n.mu.Lock()
	if p.canceled || p.ctx.Err() != nil {
		n.mu.Unlock()
		return false
	}
	p.local = true
	baseURL := n.fkcBaseURL()
	n.mu.Unlock()

	tracks, err := n.SoundCloud.Search(p.ctx, text)
	if err != nil || len(tracks) == 0 {
		slog.Warn("soundcloud_explicit_empty", "request", requestTag(p.id), "query", text, "error", err)
		_ = n.sendCancel(p.ctx, p.id)
		_ = n.reply(p, "На SoundCloud не удалось найти этот трек.")
		return true
	}
	n.startSoundCloudPlayback(p, tracks, baseURL, "explicit_voice")
	return true
}

func (n *Native) flushSoundCloudDeferred(p *nativeRequest, k websocket.MessageType, origData []byte) {
	n.mu.Lock()
	deferred := p.scDeferred
	p.scDeferred = nil
	p.scChecking = false
	drop := p.canceled || p.local
	n.mu.Unlock()
	if drop || p.ctx.Err() != nil {
		return
	}
	if err := n.down(p.ctx, k, origData); err != nil {
		return
	}
	for _, msg := range deferred {
		if err := n.down(p.ctx, k, msg); err != nil {
			return
		}
	}
}
