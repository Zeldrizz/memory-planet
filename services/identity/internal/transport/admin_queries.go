package transport

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	wire "memoryplanet/contracts/administration"
	"memoryplanet/identity/internal/administration"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/paging"
	"memoryplanet/platform/servicehttp"
)

type AdminQueries interface {
	AdminCursorScope() string
	AdminAccounts(context.Context, administration.AccountQuery) ([]wire.Account, error)
	AdminAudit(context.Context, administration.AuditQuery) ([]administration.Audit, error)
}

func (s *Server) adminQueryRoutes(mux *http.ServeMux) {
	route := func(pattern string, fn func(http.ResponseWriter, *http.Request, identity.Session) error) {
		mux.Handle(pattern, identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			session, _, err := s.authenticate(r)
			if err != nil {
				return err
			}
			if !session.User.IsAdmin {
				return fault.New("operation_not_allowed")
			}
			return fn(w, r, session)
		}), "web-bff"))
	}
	route("GET /internal/v1/admin/users", func(w http.ResponseWriter, r *http.Request, session identity.Session) error {
		params := r.URL.Query()
		query := administration.AccountQuery{Text: strings.TrimSpace(params.Get("q")), Status: params.Get("status"), Cutoff: time.Now().UTC()}
		if err := query.Validate(); err != nil {
			return err
		}
		raw, _ := json.Marshal([]string{query.Text, query.Status})
		digest := sha256.Sum256(raw)
		scope := s.AdminQueries.AdminCursorScope() + "/accounts/" + hex.EncodeToString(digest[:])
		q, err := paging.Decode(s.CursorKeys, session.User.ID, scope, params.Get("cursor"), administration.PageLimit, query.Cutoff)
		if err != nil {
			return err
		}
		query.After, query.Cutoff = q.After, q.Cutoff
		rows, err := s.AdminQueries.AdminAccounts(r.Context(), query)
		if err != nil {
			return err
		}
		page, err := paging.Complete(s.CursorKeys, q, rows, func(a wire.Account) string { return a.ID })
		if err != nil {
			return err
		}
		return servicehttp.JSON(w, 200, page)
	})
	route("GET /internal/v1/admin/audit", func(w http.ResponseWriter, r *http.Request, session identity.Session) error {
		scope := s.AdminQueries.AdminCursorScope() + "/audit"
		q, err := paging.Decode(s.CursorKeys, session.User.ID, scope, r.URL.Query().Get("cursor"), administration.PageLimit, time.Now().UTC())
		if err != nil {
			return err
		}
		query, err := administration.AuditSeek(q.Cutoff, q.After)
		if err != nil {
			return err
		}
		rows, err := s.AdminQueries.AdminAudit(r.Context(), query)
		if err != nil {
			return err
		}
		page, err := paging.Complete(s.CursorKeys, q, rows, func(a administration.Audit) string { return a.SeekKey() })
		if err != nil {
			return err
		}
		return servicehttp.JSON(w, 200, page)
	})
}
