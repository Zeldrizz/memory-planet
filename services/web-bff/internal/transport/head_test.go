package transport

import (
	"net/http"
	"strconv"
	"testing"
)

// net/http omits the upstream error body on HEAD. The public facade must
// preserve client errors without trying to decode a nonexistent JSON problem.
func TestContentHEADPreservesBodylessClientErrors(t *testing.T) {
	for _, owner := range []string{"media", "archives"} {
		for _, status := range []int{400, 401, 403, 404, 409, 410, 412, 422, 428, 429} {
			t.Run(owner+"/"+strconv.Itoa(status), func(t *testing.T) {
				server := facade(t, func(actual string, w http.ResponseWriter, r *http.Request) {
					if actual != owner || r.Method != http.MethodHead {
						t.Error("unexpected upstream")
					}
					w.Header().Set("Retry-After", "60")
					// Representation headers must not leak on an access error.
					w.Header().Set("ETag", `"private-version"`)
					w.Header().Set("Content-Length", "128")
					w.WriteHeader(status)
				})
				path := "/api/v1/media/" + actorID + "/original"
				if owner == "archives" {
					path = "/api/v1/archives/exports/" + actorID + "/content"
				}
				response := request(t, server, http.MethodHead, path, "", nil)
				requireStatus(t, response, status)
				if response.Body.Len() != 0 || response.Header().Get("ETag") != "" ||
					response.Header().Get("Content-Length") != "" {
					t.Fatal("body or private representation metadata on a rejected HEAD")
				}
				if response.Header().Get("Cache-Control") != "private, no-store" ||
					response.Header().Get("Retry-After") != "60" {
					t.Fatal("lost retry or cache policy")
				}
			})
		}
	}
}

func TestContentHEADDoesNotExposeUpstreamServerErrors(t *testing.T) {
	server := facade(t, func(_ string, w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	})
	requireStatus(t, request(t, server, http.MethodHead,
		"/api/v1/media/"+actorID+"/original", "", nil), http.StatusServiceUnavailable)
}
