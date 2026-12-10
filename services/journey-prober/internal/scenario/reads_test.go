package scenario

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"memoryplanet/journey-prober/internal/publicapi"
	"memoryplanet/platform/journey"
)

func readClient(t *testing.T, b Baseline, handler http.HandlerFunc) *publicapi.Client {
	t.Helper()
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/auth/login" {
			http.SetCookie(w, &http.Cookie{Name: "__Host-probe", Value: "private", Secure: true, HttpOnly: true, Path: "/"})
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(publicapi.Session{User: publicapi.User{ID: b.OwnerID, State: "ACTIVE"}, CSRF: "csrf", Expires: time.Now().Add(time.Hour)})
			return
		}
		if r.Method != "GET" || r.URL.Query().Get("author_id") != b.OwnerID && r.URL.Query().Get("owner_id") != b.OwnerID {
			t.Error("read journey lost its explicit owner or changed state")
		}
		w.Header().Set("Content-Type", "application/json")
		handler(w, r)
	}))
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13}
	server.StartTLS()
	t.Cleanup(server.Close)
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	client, err := publicapi.New(publicapi.Options{Origin: server.URL, Roots: roots, Credentials: publicapi.Credentials{Email: "probe@example.test", Password: "private", UserID: b.OwnerID}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}

func listResponse(b Baseline) []summary {
	items := make([]summary, 0, LibraryPageSize)
	for _, record := range b.Records {
		p := record.Point
		items = append(items, summary{ID: record.ID, Owner: b.OwnerID, Title: record.Title, State: "PUBLISHED", Version: 1, Location: &p})
	}
	return items
}
func mapResponse(b Baseline) []mapItem {
	items := make([]mapItem, 0, LibraryPageSize)
	for _, record := range b.Records {
		p := record.Point
		items = append(items, mapItem{Type: "pin", ID: record.ID, Owner: b.OwnerID, Title: record.Title, Count: 1, Lon: p.Lon, Lat: p.Lat, Bounds: Bounds{West: p.Lon, East: p.Lon, South: p.Lat, North: p.Lat}})
	}
	return items
}
func cluster(records []Record, token string) mapItem {
	item := mapItem{Type: "cluster", Count: len(records), Token: token, Bounds: Bounds{West: 180, East: -180, South: 90, North: -90}}
	for _, record := range records {
		p := record.Point
		item.Lon += p.Lon
		item.Lat += p.Lat
		item.Bounds.West = min(item.Bounds.West, p.Lon)
		item.Bounds.East = max(item.Bounds.East, p.Lon)
		item.Bounds.South = min(item.Bounds.South, p.Lat)
		item.Bounds.North = max(item.Bounds.North, p.Lat)
	}
	item.Lon /= float64(len(records))
	item.Lat /= float64(len(records))
	return item
}
func mapPage(b Baseline, items []mapItem) map[string]any {
	return map[string]any{"viewport_id": b.Namespace, "clustering_version": "grid-v1", "truncated": false, "items": items}
}

func TestReadsVerifyKnownDataWithPinsAndClusters(t *testing.T) {
	for _, clustered := range []bool{false, true} {
		t.Run(map[bool]string{false: "pins", true: "clusters"}[clustered], func(t *testing.T) {
			b := sampleBaseline()
			items := mapResponse(b)
			if clustered {
				items = []mapItem{cluster(b.Records[:20], "opaque-token-a"), cluster(b.Records[20:], "opaque-token-b")}
			}
			var requests atomic.Int32
			client := readClient(t, b, func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				switch r.URL.Path {
				case "/api/v1/map/memories":
					if r.URL.Query().Get("tag_id") != b.TagID || r.URL.Query().Get("viewport_id") != b.Namespace || r.URL.Query().Get("zoom") != "13" {
						t.Error("map scope lost")
					}
					json.NewEncoder(w).Encode(mapPage(b, items))
				case "/api/v1/memories":
					if r.URL.Query().Get("limit") != "50" || r.URL.Query().Get("tag_id") != b.TagID {
						t.Error("complete page scope lost")
					}
					json.NewEncoder(w).Encode(map[string]any{"items": listResponse(b)})
				default:
					record := b.Records[0]
					json.NewEncoder(w).Encode(map[string]any{"id": record.ID, "owner_id": b.OwnerID, "title": record.Title, "body_markdown": record.Body, "state": "PUBLISHED", "version": 1, "location": record.Point, "tag_ids": []string{b.TagID}, "media": []any{}})
				}
			})
			reads, err := NewReads(client, b)
			if err != nil {
				t.Fatal(err)
			}

			for _, which := range []journey.Scenario{journey.Globe, journey.List, journey.Card} {
				elapsed, err := reads.Run(t.Context(), which)
				if err != nil || elapsed <= 0 {
					t.Fatal(which, elapsed, err)
				}
			}
			if requests.Load() != 3 {
				t.Fatal("read scenario retried or issued extra application requests", requests.Load())
			}
		})
	}
}

func TestGlobeRejectsPartialDuplicateAndWrongGeometry(t *testing.T) {
	changes := map[string]func(Baseline, map[string]any){
		"empty":                   func(b Baseline, p map[string]any) { p["items"] = []mapItem{} },
		"wrong viewport":          func(b Baseline, p map[string]any) { p["viewport_id"] = "other" },
		"missing truncation flag": func(b Baseline, p map[string]any) { delete(p, "truncated") },
		"truncated":               func(b Baseline, p map[string]any) { p["truncated"] = true },
		"wrong grid":              func(b Baseline, p map[string]any) { p["clustering_version"] = "unknown" },
		"lost record":             func(b Baseline, p map[string]any) { p["items"] = p["items"].([]mapItem)[:49] },
		"duplicate pin":           func(b Baseline, p map[string]any) { v := p["items"].([]mapItem); v[1] = v[0] },
		"false count":             func(b Baseline, p map[string]any) { v := p["items"].([]mapItem); v[0].Count = 2 },
		"displaced pin":           func(b Baseline, p map[string]any) { v := p["items"].([]mapItem); v[0].Lon += 0.01 },
		"unknown pin":             func(b Baseline, p map[string]any) { v := p["items"].([]mapItem); v[0].ID = b.Namespace },
		"wrong owner":             func(b Baseline, p map[string]any) { v := p["items"].([]mapItem); v[0].Owner = b.Namespace },
		"false cluster coverage": func(b Baseline, p map[string]any) {
			a := cluster(b.Records, "a")
			c := a
			c.Token = "b"
			a.Count = 20
			c.Count = 30
			p["items"] = []mapItem{a, c}
		},
		"missing token": func(b Baseline, p map[string]any) { a := cluster(b.Records, ""); p["items"] = []mapItem{a} },
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			b := sampleBaseline()
			page := mapPage(b, mapResponse(b))
			change(b, page)
			client := readClient(t, b, func(w http.ResponseWriter, r *http.Request) { json.NewEncoder(w).Encode(page) })
			reads, _ := NewReads(client, b)
			_, err := reads.Run(t.Context(), journey.Globe)
			if !errors.Is(err, ErrResponse) {
				t.Fatal("invalid map accepted", err)
			}
		})
	}
}

func TestListRejectsMissingDuplicateForeignAndChangedRecords(t *testing.T) {
	changes := map[string]func([]summary) []summary{
		"missing":          func(v []summary) []summary { return v[:49] },
		"duplicate":        func(v []summary) []summary { v[1] = v[0]; return v },
		"foreign":          func(v []summary) []summary { v[0].Owner = "other"; return v },
		"text changed":     func(v []summary) []summary { v[0].Title = "other"; return v },
		"not published":    func(v []summary) []summary { v[0].State = "DRAFT"; return v },
		"missing location": func(v []summary) []summary { v[0].Location = nil; return v },
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			b := sampleBaseline()
			items := change(listResponse(b))
			client := readClient(t, b, func(w http.ResponseWriter, r *http.Request) {
				json.NewEncoder(w).Encode(map[string]any{"items": items})
			})
			reads, _ := NewReads(client, b)
			_, err := reads.Run(t.Context(), journey.List)
			if !errors.Is(err, ErrResponse) {
				t.Fatal("invalid list accepted", err)
			}
		})
	}
}

func TestReadsRejectEmptySuccessAndNeverRetryServiceFailure(t *testing.T) {
	for _, which := range []journey.Scenario{journey.Globe, journey.List, journey.Card} {
		for _, status := range []int{200, 429, 503} {
			t.Run(string(which)+http.StatusText(status), func(t *testing.T) {
				b := sampleBaseline()
				var calls atomic.Int32
				client := readClient(t, b, func(w http.ResponseWriter, r *http.Request) {
					calls.Add(1)
					w.WriteHeader(status)
					w.Write([]byte("{}"))
				})
				reads, _ := NewReads(client, b)
				_, err := reads.Run(t.Context(), which)
				if err == nil || calls.Load() != 1 {
					t.Fatal("invalid result accepted or retried", calls.Load(), err)
				}
			})
		}
	}
}

func TestReadBindingAndCanceledPreparationFailClosed(t *testing.T) {
	b := sampleBaseline()
	client := readClient(t, b, func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected action") })
	wrong := b
	wrong.OwnerID = b.Namespace
	if _, err := NewReads(client, wrong); err == nil {
		t.Fatal("foreign baseline accepted")
	}
	reads, _ := NewReads(client, b)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	elapsed, err := reads.Run(ctx, journey.Card)
	if err == nil || elapsed != 0 {
		t.Fatal("failed authentication was measured as an action", elapsed, err)
	}
	if _, err = reads.Run(t.Context(), journey.Publish); !errors.Is(err, ErrScenario) {
		t.Fatal("mutating scenario dispatched as read")
	}
}

func TestReadsFreezeExpectedDataAfterBinding(t *testing.T) {
	b := sampleBaseline()
	expected := b.Records[0]
	response := map[string]any{"id": expected.ID, "owner_id": b.OwnerID, "title": expected.Title, "body_markdown": expected.Body, "state": "PUBLISHED", "version": 1, "location": expected.Point, "tag_ids": []string{b.TagID}, "media": []any{}}
	client := readClient(t, b, func(w http.ResponseWriter, r *http.Request) { json.NewEncoder(w).Encode(response) })
	reads, _ := NewReads(client, b)
	b.Records[0] = Record{}
	if _, err := reads.Run(t.Context(), journey.Card); err != nil {
		t.Fatal("caller changed bound expectations", err)
	}
}

func TestCardRejectsChangedContent(t *testing.T) {
	for _, field := range []string{"body_markdown", "title", "owner_id", "id", "location", "media", "tag_ids"} {
		t.Run(field, func(t *testing.T) {
			b := sampleBaseline()
			expected := b.Records[0]
			response := map[string]any{"id": expected.ID, "owner_id": b.OwnerID, "title": expected.Title, "body_markdown": expected.Body, "state": "PUBLISHED", "version": 1, "location": expected.Point, "tag_ids": []string{b.TagID}, "media": []any{}}
			response[field] = nil
			client := readClient(t, b, func(w http.ResponseWriter, r *http.Request) { json.NewEncoder(w).Encode(response) })
			reads, _ := NewReads(client, b)
			_, err := reads.Run(t.Context(), journey.Card)
			if !errors.Is(err, ErrResponse) {
				t.Fatal("incomplete card accepted", err)
			}
		})
	}
}
