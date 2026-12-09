package transport

import (
	"net/http"
	"strings"

	"memoryplanet/memories/internal/memory"
	"memoryplanet/platform/fault"
)

type publicCommandReplay struct {
	Mutation memory.Mutation
	Found    bool
	Scope    RequestScope
}

// Look up a previous public command before fetching mutable source data. The
// response still passes through the normal authenticated read and ACL checks.
func (s *Server) replayPublicCommand(w http.ResponseWriter, r *http.Request, input any) (publicCommandReplay, error) {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return publicCommandReplay{}, fault.New("authentication_required")
	}
	claims, err := s.Authority.Authorize(r.Context(), token, r.TLS, "memory:user-command")
	if err != nil {
		return publicCommandReplay{}, err
	}
	c, err := command(r, Principal{Actor: claims.Subject}, input)
	if err != nil {
		return publicCommandReplay{}, err
	}
	scope, err := s.requestScope(w, r, claims.Subject, nil)
	if err != nil {
		return publicCommandReplay{}, err
	}
	var out memory.Mutation
	found := false
	err = s.Within(r.Context(), scope, func(repo Repository) error {
		var err error
		out, found, err = repo.ReplayPublicCommand(r.Context(), c)
		return err
	})
	return publicCommandReplay{Mutation: out, Found: found, Scope: scope}, err
}
