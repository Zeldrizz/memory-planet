package transport

import (
	"context"
	"github.com/google/uuid"
	wire "memoryplanet/contracts/administration"
	"memoryplanet/identity/internal/administration"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
	"net/http"
	"strconv"
	"strings"
	"unicode/utf8"
)

type AdminQueries interface {
	AdminAccounts(context.Context, string, string, string) (wire.AccountPage, error)
	AdminAudit(context.Context, int64) (administration.AuditPage, error)
}

func (s *Server) adminQueryRoutes(mux *http.ServeMux) {
	route := func(pattern string, fn func(http.ResponseWriter, *http.Request) error) {
		mux.Handle(pattern, identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			session, _, err := s.authenticate(r)
			if err != nil {
				return err
			}
			if !session.User.IsAdmin {
				return fault.New("operation_not_allowed")
			}
			return fn(w, r)
		}), "web-bff"))
	}
	route("GET /internal/v1/admin/users", func(w http.ResponseWriter, r *http.Request) error {
		q := r.URL.Query()
		query, status, after := strings.TrimSpace(q.Get("q")), q.Get("status"), q.Get("cursor")
		if len(query) > 200 || !utf8.ValidString(query) ||
			(status != "" && status != "active" && status != "blocked" && status != "pending" && status != "deleted") {
			return fault.New("invalid_request")
		}
		if after != "" {
			if _, err := uuid.Parse(after); err != nil {
				return fault.New("invalid_request")
			}
		}
		out, err := s.AdminQueries.AdminAccounts(r.Context(), query, status, after)
		if err != nil {
			return err
		}
		return servicehttp.JSON(w, 200, out)
	})
	route("GET /internal/v1/admin/audit", func(w http.ResponseWriter, r *http.Request) error {
		var before int64
		if value := r.URL.Query().Get("cursor"); value != "" {
			var err error
			before, err = strconv.ParseInt(value, 10, 64)
			if err != nil || before < 1 {
				return fault.New("invalid_request")
			}
		}
		out, err := s.AdminQueries.AdminAudit(r.Context(), before)
		if err != nil {
			return err
		}
		return servicehttp.JSON(w, 200, out)
	})
}
