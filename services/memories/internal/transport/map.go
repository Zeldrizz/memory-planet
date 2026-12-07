package transport

import (
	"net/http"
	"strings"

	"memoryplanet/platform/fault"
)

func (s *Server) mapActor(r *http.Request) (string, error) {
	const prefix = "Bearer "
	token := r.Header.Get("Authorization")
	if !strings.HasPrefix(token, prefix) {
		return "", fault.New("authentication_required")
	}
	claims, err := s.Authority.Authorize(
		r.Context(),
		strings.TrimPrefix(token, prefix),
		r.TLS,
		"memory:user-command",
	)
	return claims.Subject, err
}
