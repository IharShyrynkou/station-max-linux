package bridge

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	common "github.com/freequasar/quasar-go-genproto/proto/alice/megamind/protos/common"
	device "github.com/freequasar/quasar-go-genproto/proto/alice/protos/api/alicekit/common/device_state"
	directives "github.com/freequasar/quasar-go-genproto/proto/alice/protos/api/alicekit/directives"
	request "github.com/freequasar/quasar-go-genproto/proto/alice/protos/api/alicekit/events/alice_request"
	response "github.com/freequasar/quasar-go-genproto/proto/alice/protos/api/alicekit/events/alice_response"
	header "github.com/freequasar/quasar-go-genproto/proto/alice/protos/api/alicekit/events/common/event_header"
	client "github.com/freequasar/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/client"
	server "github.com/freequasar/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/server"
	"google.golang.org/protobuf/types/known/structpb"

	"quasarbridge/internal/wire"
)

func newMockSoundCloudServer(t *testing.T) (*httptest.Server, *SoundCloudClient) {
	t.Helper()
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/":
			w.Header().Set("Content-Type", "text/html")
			_, _ = w.Write([]byte(`<html><script crossorigin src="https://a-v2.sndcdn.com/assets/app-123.js"></script></html>`))
		case "/search/tracks":
			if r.URL.Query().Get("client_id") != "testclientid1234567890" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			q := strings.ToLower(r.URL.Query().Get("q"))
			var items []any
			if strings.Contains(q, "государств") {
				items = append(items, map[string]any{
					"id":                  int64(13628372),
					"title":               "Lumen - Государство (Remix)",
					"duration":            int64(160000),
					"playback_count":      int64(900000),
					"track_authorization": "auth-remix",
					"user":                map[string]any{"username": "DJRemix"},
					"media": map[string]any{
						"transcodings": []any{
							map[string]any{
								"url":     srv.URL + "/media/hls/13628372-remix",
								"snipped": false,
								"format":  map[string]any{"protocol": "hls", "mime_type": `audio/mp4; codecs="mp4a.40.2"`},
							},
						},
					},
				})
				items = append(items, map[string]any{
					"id":                  int64(164407715),
					"title":               "Lumen - Государство",
					"duration":            int64(159184),
					"playback_count":      int64(120000),
					"track_authorization": "auth-orig",
					"user":                map[string]any{"username": "LumenOfficial"},
					"media": map[string]any{
						"transcodings": []any{
							map[string]any{
								"url":     srv.URL + "/media/hls/164407715",
								"snipped": false,
								"format":  map[string]any{"protocol": "hls", "mime_type": `audio/mp4; codecs="mp4a.40.2"`},
							},
						},
					},
				})
			} else if strings.Contains(q, "шире") || strings.Contains(q, "центр") || strings.Contains(q, "плюх") {
				items = append(items, map[string]any{
					"id":                  int64(1949648051),
					"title":               "Давай делай шире круг (при уч. Витя АК, НоГГано & 5 Плюх)",
					"duration":            int64(328849),
					"playback_count":      int64(500000),
					"track_authorization": "auth-centr-1",
					"user":                map[string]any{"username": "CENTR"},
					"media": map[string]any{
						"transcodings": []any{
							map[string]any{
								"url":     srv.URL + "/media/prog/1949648051",
								"snipped": false,
								"format":  map[string]any{"protocol": "progressive", "mime_type": "audio/mpeg"},
							},
						},
					},
				})
				items = append(items, map[string]any{
					"id":                  int64(12567292),
					"title":               "Витя АК, НоГГано, Гуф, 5 плюх - Давай делай шире круг",
					"duration":            int64(328797),
					"playback_count":      int64(250000),
					"track_authorization": "auth-centr-2",
					"user":                map[string]any{"username": "BrataN"},
					"media": map[string]any{
						"transcodings": []any{
							map[string]any{
								"url":     srv.URL + "/media/hls/12567292",
								"snipped": false,
								"format":  map[string]any{"protocol": "hls", "mime_type": `audio/mp4; codecs="mp4a.40.2"`},
							},
						},
					},
				})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"collection": items})
		case "/media/hls/164407715":
			_ = json.NewEncoder(w).Encode(map[string]any{"url": srv.URL + "/cdn/164407715/playlist.m3u8"})
		case "/cdn/164407715/playlist.m3u8":
			_, _ = w.Write([]byte("#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-MAP:URI=\"" + srv.URL + "/cdn/164407715/init.mp4\"\n#EXTINF:10.0,\n" + srv.URL + "/cdn/164407715/seg0.m4s\n#EXTINF:10.0,\n" + srv.URL + "/cdn/164407715/seg1.m4s\n"))
		case "/cdn/164407715/init.mp4":
			_, _ = w.Write([]byte("FTYP_INIT_"))
		case "/cdn/164407715/seg0.m4s":
			_, _ = w.Write([]byte("SEG0_"))
		case "/cdn/164407715/seg1.m4s":
			_, _ = w.Write([]byte("SEG1"))
		case "/media/prog/1949648051":
			_ = json.NewEncoder(w).Encode(map[string]any{"url": srv.URL + "/cdn/1949648051/track.mp3"})
		case "/cdn/1949648051/track.mp3":
			w.Header().Set("Content-Type", "audio/mpeg")
			http.ServeContent(w, r, "track.mp3", time.Unix(0, 0), strings.NewReader("ID3_CENTR_MP3_STREAM"))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	sc := NewSoundCloudClient(SoundCloudConfig{ClientID: "testclientid1234567890"})
	sc.webBase = srv.URL
	sc.apiBase = srv.URL
	return srv, sc
}

func TestSoundCloudSearchFilteringAndAudioProxy(t *testing.T) {
	_, sc := newMockSoundCloudServer(t)

	// 1. Non-remix original should outrank remix even with fewer total plays.
	tracks, err := sc.Search(context.Background(), "включи Lumen Государство")
	if err != nil || len(tracks) < 2 {
		t.Fatalf("Search failed: tracks=%+v err=%v", tracks, err)
	}
	if tracks[0].ID != "164407715" {
		t.Fatalf("expected non-remix 164407715 first, got %s (%s)", tracks[0].ID, tracks[0].Title)
	}

	// 2. fMP4 playlist concatenation via /sc-audio/<id>.m4a
	req := httptest.NewRequest(http.MethodGet, "/sc-audio/164407715.m4a", nil)
	rec := httptest.NewRecorder()
	sc.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "audio/mp4" {
		t.Fatalf("fMP4 proxy status=%d ct=%q", rec.Code, rec.Header().Get("Content-Type"))
	}
	if got := rec.Body.String(); got != "FTYP_INIT_SEG0_SEG1" {
		t.Fatalf("concatenated fMP4 = %q, want FTYP_INIT_SEG0_SEG1", got)
	}

	// 3. Translit matching: Russian "центр шире круг" matches CENTR + progressive MP3 Range proxy.
	centrTracks, err := sc.Search(context.Background(), "включи центр шире круг")
	if err != nil || len(centrTracks) == 0 || centrTracks[0].ID != "1949648051" {
		t.Fatalf("CENTR search failed: tracks=%+v err=%v", centrTracks, err)
	}
	reqMP3 := httptest.NewRequest(http.MethodGet, "/sc-audio/1949648051.mp3", nil)
	reqMP3.Header.Set("Range", "bytes=0-8")
	recMP3 := httptest.NewRecorder()
	sc.ServeHTTP(recMP3, reqMP3)
	if recMP3.Code != http.StatusPartialContent || recMP3.Body.String() != "ID3_CENTR" {
		t.Fatalf("MP3 range status=%d body=%q", recMP3.Code, recMP3.Body.String())
	}
}

func TestNativeSoundCloudMismatchOpenSearchAndExplicit(t *testing.T) {
	_, sc := newMockSoundCloudServer(t)

	var mu sync.Mutex
	var downFrames []*wire.Frame
	up := func(ctx context.Context, k websocket.MessageType, data []byte) error { return nil }
	down := func(ctx context.Context, k websocket.MessageType, data []byte) error {
		f := wire.Decode(data, wire.ServerToClient)
		mu.Lock()
		downFrames = append(downFrames, &f)
		mu.Unlock()
		return nil
	}

	n := NewNative(context.Background(), up, down, &fakeMusicFallback{})
	n.FkCensor = NewFkCensorCatalog(FkCensorConfig{Disabled: true})
	n.FkCensorBaseURL = "http://127.0.0.1:8443"
	n.SoundCloud = sc
	defer n.Close()

	sendReq := func(id, text string, stream int64) {
		msg := &client.TClientMessage{
			Message: &client.TClientMessage_Event{
				Event: &client.TClientMessage_TEvent{
					Header: &header.TEventHeader{MessageId: id, StreamId: new(stream)},
					Event: &client.TClientMessage_TEvent_TextInput{
						TextInput: &request.TAliceRequestProto{
							Header: &request.TAliceRequestProto_THeader{RequestId: new(id), DialogId: new("dlg")},
							Request: &request.TAliceRequestProto_TRequest{
								Event: &common.TEvent{Type: common.EEventType_text_input.Enum(), Text: new(text)},
							},
						},
					},
				},
			},
		}
		b, _ := (wire.Frame{Client: msg, Prefix: []byte("AAPI")}).Marshal()
		if err := n.Client(context.Background(), websocket.MessageBinary, b); err != nil {
			t.Fatal(err)
		}
		time.Sleep(25 * time.Millisecond)
	}

	// 1. Mismatch guard: user wants "Lumen Государство", Yandex returns "Sid & Nancy".
	sendReq("req-mis-1", "Включи Lumen \"Государство\"", 10)
	wrongPayload, _ := structpb.NewStruct(map[string]any{
		"stream":   map[string]any{"id": "39412260", "url": "https://yandex.net/sid.mp4", "format": "MP3"},
		"metadata": map[string]any{"title": "Sid & Nancy", "subtitle": "Lumen"},
	})
	wrongMsg := &server.TServerMessage{
		Message: &server.TServerMessage_Event{
			Event: &server.TServerMessage_TEvent{
				Header: &header.TEventHeader{MessageId: "srv-mis-1", RefMessageId: "req-mis-1"},
				Event: &server.TServerMessage_TEvent_AliceResponse{
					AliceResponse: &response.TAliceResponseProto{
						Response: &response.TAliceResponseProto_TResponse{
							Directives: []*directives.TDirective{
								{Type: "client_action", Name: "audio_play", PayloadType: &directives.TDirective_Payload{Payload: wrongPayload}},
							},
						},
					},
				},
			},
		},
	}
	bWrong, _ := (wire.Frame{Server: wrongMsg, Prefix: []byte("AAPI")}).Marshal()
	if err := n.Server(context.Background(), websocket.MessageBinary, bWrong); err != nil {
		t.Fatal(err)
	}
	time.Sleep(60 * time.Millisecond)
	mu.Lock()
	var scURL string
	for _, df := range downFrames {
		if ar := df.Server.GetEvent().GetAliceResponse(); ar != nil {
			for _, d := range ar.GetResponse().GetDirectives() {
				if d.GetName() == "audio_play" {
					scURL, _ = d.GetPayload().AsMap()["stream"].(map[string]any)["url"].(string)
				}
			}
		}
	}
	downFrames = nil
	mu.Unlock()
	if scURL != "http://127.0.0.1:8443/sc-audio/164407715.m4a" {
		t.Fatalf("mismatch override url = %q, want .../164407715.m4a", scURL)
	}

	// 2. Non-mismatch: user asks for "Lumen Государство" NO—ask for matching track "Леди Пиво", Yandex returns "Леди Пиво" -> untouched!
	sendReq("req-ok-1", "Включи Леди Пиво", 11)
	okPayload, _ := structpb.NewStruct(map[string]any{
		"stream":   map[string]any{"id": "80029858", "url": "https://yandex.net/lady.mp3", "format": "MP3"},
		"metadata": map[string]any{"title": "Леди Пиво", "subtitle": "Band"},
	})
	okMsg := &server.TServerMessage{
		Message: &server.TServerMessage_Event{
			Event: &server.TServerMessage_TEvent{
				Header: &header.TEventHeader{MessageId: "srv-ok-1", RefMessageId: "req-ok-1"},
				Event: &server.TServerMessage_TEvent_AliceResponse{
					AliceResponse: &response.TAliceResponseProto{
						Response: &response.TAliceResponseProto_TResponse{
							Directives: []*directives.TDirective{
								{Type: "client_action", Name: "audio_play", PayloadType: &directives.TDirective_Payload{Payload: okPayload}},
							},
						},
					},
				},
			},
		},
	}
	bOK, _ := (wire.Frame{Server: okMsg, Prefix: []byte("AAPI")}).Marshal()
	_ = n.Server(context.Background(), websocket.MessageBinary, bOK)
	time.Sleep(30 * time.Millisecond)
	mu.Lock()
	var keptURL string
	for _, df := range downFrames {
		if ar := df.Server.GetEvent().GetAliceResponse(); ar != nil {
			for _, d := range ar.GetResponse().GetDirectives() {
				if d.GetName() == "audio_play" {
					keptURL, _ = d.GetPayload().AsMap()["stream"].(map[string]any)["url"].(string)
				}
			}
		}
	}
	downFrames = nil
	mu.Unlock()
	if keptURL != "https://yandex.net/lady.mp3" {
		t.Fatalf("matching Yandex track was modified unexpectedly: %q", keptURL)
	}

	// 3. Explicit SoundCloud command + "дальше" queue step.
	sendReq("req-exp-1", "Включи на саундклауде центр шире круг", 12)
	time.Sleep(40 * time.Millisecond)
	mu.Lock()
	var expURL, activeStreamID string
	for _, df := range downFrames {
		if ar := df.Server.GetEvent().GetAliceResponse(); ar != nil {
			for _, d := range ar.GetResponse().GetDirectives() {
				if d.GetName() == "audio_play" {
					st := d.GetPayload().AsMap()["stream"].(map[string]any)
					expURL, _ = st["url"].(string)
					activeStreamID, _ = st["id"].(string)
				}
			}
		}
	}
	downFrames = nil
	mu.Unlock()
	if expURL != "http://127.0.0.1:8443/sc-audio/1949648051.mp3" {
		t.Fatalf("explicit soundcloud url = %q", expURL)
	}

	nextMsg := &client.TClientMessage{
		Message: &client.TClientMessage_Event{
			Event: &client.TClientMessage_TEvent{
				Header: &header.TEventHeader{MessageId: "req-sc-next", StreamId: new(int64(13))},
				Event: &client.TClientMessage_TEvent_TextInput{
					TextInput: &request.TAliceRequestProto{
						Header: &request.TAliceRequestProto_THeader{RequestId: new("req-sc-next")},
						Request: &request.TAliceRequestProto_TRequest{
							DeviceStateType: &request.TAliceRequestProto_TRequest_DeviceState{
								DeviceState: &device.TDeviceState{
									AudioPlayer: &device.TDeviceState_TAudioPlayer{
										PlayerState:      device.TDeviceState_TAudioPlayer_Playing.Enum(),
										CurrentlyPlaying: &device.TDeviceState_TAudioPlayer_TCurrentlyPlaying{StreamId: new(activeStreamID)},
									},
								},
							},
							Event: &common.TEvent{Type: common.EEventType_text_input.Enum(), Text: new("дальше")},
						},
					},
				},
			},
		},
	}
	bNext, _ := (wire.Frame{Client: nextMsg, Prefix: []byte("AAPI")}).Marshal()
	_ = n.Client(context.Background(), websocket.MessageBinary, bNext)
	time.Sleep(40 * time.Millisecond)
	mu.Lock()
	var stepURL string
	for _, df := range downFrames {
		if ar := df.Server.GetEvent().GetAliceResponse(); ar != nil {
			for _, d := range ar.GetResponse().GetDirectives() {
				if d.GetName() == "audio_play" {
					stepURL, _ = d.GetPayload().AsMap()["stream"].(map[string]any)["url"].(string)
				}
			}
		}
	}
	mu.Unlock()
	if stepURL != "http://127.0.0.1:8443/sc-audio/12567292.m4a" {
		t.Fatalf("soundcloud next track = %q, want .../12567292.m4a", stepURL)
	}
}

func TestSoundCloudOpenSearchRefusalAndFkCensorPriority(t *testing.T) {
	srv, sc := newMockSoundCloudServer(t)
	fkSrv, _ := newTestAudioServer(t)
	fkCat := NewFkCensorCatalog(FkCensorConfig{ListURL: fkSrv.URL + "/list_v2.json"})
	if err := fkCat.Refresh(context.Background()); err != nil {
		t.Fatalf("FkCensor Refresh failed: %v", err)
	}

	var mu sync.Mutex
	var downFrames []*wire.Frame
	fb := &fakeMusicFallback{}
	up := func(ctx context.Context, k websocket.MessageType, data []byte) error { return nil }
	down := func(ctx context.Context, k websocket.MessageType, data []byte) error {
		f := wire.Decode(data, wire.ServerToClient)
		mu.Lock()
		downFrames = append(downFrames, &f)
		mu.Unlock()
		return nil
	}

	n := NewNative(context.Background(), up, down, fb)
	n.FkCensor = fkCat
	n.FkCensorBaseURL = "http://127.0.0.1:8443"
	n.SoundCloud = sc
	defer n.Close()

	sendReq := func(id, text string, stream int64) {
		msg := &client.TClientMessage{
			Message: &client.TClientMessage_Event{
				Event: &client.TClientMessage_TEvent{
					Header: &header.TEventHeader{MessageId: id, StreamId: new(stream)},
					Event: &client.TClientMessage_TEvent_TextInput{
						TextInput: &request.TAliceRequestProto{
							Header: &request.TAliceRequestProto_THeader{RequestId: new(id), DialogId: new("dlg")},
							Request: &request.TAliceRequestProto_TRequest{
								Event: &common.TEvent{Type: common.EEventType_text_input.Enum(), Text: new(text)},
							},
						},
					},
				},
			},
		}
		b, _ := (wire.Frame{Client: msg, Prefix: []byte("AAPI")}).Marshal()
		if err := n.Client(context.Background(), websocket.MessageBinary, b); err != nil {
			t.Fatal(err)
		}
		time.Sleep(25 * time.Millisecond)
	}

	collectAudioURL := func() string {
		mu.Lock()
		defer mu.Unlock()
		var out string
		for _, df := range downFrames {
			if ar := df.Server.GetEvent().GetAliceResponse(); ar != nil {
				for _, d := range ar.GetResponse().GetDirectives() {
					if d.GetName() == "audio_play" {
						out, _ = d.GetPayload().AsMap()["stream"].(map[string]any)["url"].(string)
					}
				}
			}
		}
		downFrames = nil
		return out
	}

	// 1. OpenSearch fallback (open_search + screen_on) -> plays from SoundCloud.
	sendReq("req-os-1", "Включи Центр Шире круг", 20)
	osMsg := &server.TServerMessage{
		Message: &server.TServerMessage_Event{
			Event: &server.TServerMessage_TEvent{
				Header: &header.TEventHeader{MessageId: "srv-os-1", RefMessageId: "req-os-1"},
				Event: &server.TServerMessage_TEvent_AliceResponse{
					AliceResponse: &response.TAliceResponseProto{
						Response: &response.TAliceResponseProto_TResponse{
							Directives: []*directives.TDirective{
								{Type: "client_action", Name: "open_search"},
								{Type: "client_action", Name: "screen_on"},
							},
						},
					},
				},
			},
		},
	}
	bOS, _ := (wire.Frame{Server: osMsg, Prefix: []byte("AAPI")}).Marshal()
	if err := n.Server(context.Background(), websocket.MessageBinary, bOS); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if got := collectAudioURL(); got != "http://127.0.0.1:8443/sc-audio/1949648051.mp3" {
		t.Fatalf("open_search SoundCloud fallback url = %q, want .../1949648051.mp3", got)
	}

	// 2. Cloud refusal on music request absent from FkCensor -> plays from SoundCloud (not LLM).
	sendReq("req-ref-sc-1", "Поставь Lumen Государство", 21)
	refMsg := &server.TServerMessage{
		Message: &server.TServerMessage_Event{
			Event: &server.TServerMessage_TEvent{
				Header: &header.TEventHeader{MessageId: "srv-ref-sc-1", RefMessageId: "req-ref-sc-1"},
				Event: &server.TServerMessage_TEvent_AliceResponse{
					AliceResponse: &response.TAliceResponseProto{
						VoiceResponse: &response.TAliceResponseProto_TVoiceResponse{
							OutputSpeech: &response.TAliceResponseProto_TVoiceResponse_TOutputSpeech{
								Text: new("К сожалению, этого трека нет в Яндекс Музыке."),
							},
						},
					},
				},
			},
		},
	}
	bRef, _ := (wire.Frame{Server: refMsg, Prefix: []byte("AAPI")}).Marshal()
	if err := n.Server(context.Background(), websocket.MessageBinary, bRef); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if got := collectAudioURL(); got != "http://127.0.0.1:8443/sc-audio/164407715.m4a" {
		t.Fatalf("music refusal SoundCloud fallback url = %q, want .../164407715.m4a", got)
	}
	if fb.called {
		t.Fatal("LLM fallback must not be invoked when SoundCloud plays refused music")
	}

	// 3. FkCensor priority over SoundCloud: known FkCensor track uses /fkc-audio/ even with SoundCloud enabled.
	sendReq("req-fkc-1", "Включи Валентин Стрыкало Отель Кооператор", 22)
	fkRefMsg := &server.TServerMessage{
		Message: &server.TServerMessage_Event{
			Event: &server.TServerMessage_TEvent{
				Header: &header.TEventHeader{MessageId: "srv-fkc-1", RefMessageId: "req-fkc-1"},
				Event: &server.TServerMessage_TEvent_AliceResponse{
					AliceResponse: &response.TAliceResponseProto{
						VoiceResponse: &response.TAliceResponseProto_TVoiceResponse{
							OutputSpeech: &response.TAliceResponseProto_TVoiceResponse_TOutputSpeech{
								Text: new("К сожалению, не смогла найти это."),
							},
						},
					},
				},
			},
		},
	}
	bFkRef, _ := (wire.Frame{Server: fkRefMsg, Prefix: []byte("AAPI")}).Marshal()
	if err := n.Server(context.Background(), websocket.MessageBinary, bFkRef); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if got := collectAudioURL(); got != "http://127.0.0.1:8443/fkc-audio/600000001000001.mp3" {
		t.Fatalf("expected FkCensor priority url .../600000001000001.mp3, got %q", got)
	}

	// 4. Non-music refusal must still fall back to LLM, not SoundCloud.
	sendReq("req-llm-1", "Кто написал войну и мир", 23)
	llmRefMsg := &server.TServerMessage{
		Message: &server.TServerMessage_Event{
			Event: &server.TServerMessage_TEvent{
				Header: &header.TEventHeader{MessageId: "srv-llm-1", RefMessageId: "req-llm-1"},
				Event: &server.TServerMessage_TEvent_AliceResponse{
					AliceResponse: &response.TAliceResponseProto{
						VoiceResponse: &response.TAliceResponseProto_TVoiceResponse{
							OutputSpeech: &response.TAliceResponseProto_TVoiceResponse_TOutputSpeech{
								Text: new("К сожалению, не знаю ответа."),
							},
						},
					},
				},
			},
		},
	}
	bLLM, _ := (wire.Frame{Server: llmRefMsg, Prefix: []byte("AAPI")}).Marshal()
	if err := n.Server(context.Background(), websocket.MessageBinary, bLLM); err != nil {
		t.Fatal(err)
	}
	time.Sleep(40 * time.Millisecond)
	if !fb.called {
		t.Fatal("expected non-music refusal to use LLM fallback")
	}

	// 5. Disabled config & validation checks.
	disabledSC := NewSoundCloudClient(SoundCloudConfig{Disabled: true})
	disabledSC.apiBase = srv.URL
	reqDisabled := httptest.NewRequest(http.MethodGet, "/sc-audio/1949648051.mp3", nil)
	recDisabled := httptest.NewRecorder()
	disabledSC.ServeHTTP(recDisabled, reqDisabled)
	if recDisabled.Code != http.StatusNotFound {
		t.Fatalf("disabled ServeHTTP status = %d, want 404", recDisabled.Code)
	}
	badCfg := SoundCloudConfig{RequestTimeoutMS: 200000}
	if err := badCfg.Validate(); err == nil {
		t.Fatal("expected SoundCloudConfig.Validate error for out-of-range timeout")
	}
}
