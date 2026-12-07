// Package transport exposes private identity contracts over authenticated mTLS.
package transport

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/netip"
	"strings"
	"time"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/identity/internal/identity"
	"memoryplanet/identity/internal/signing"
	"memoryplanet/platform/correlation"
	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/fault"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/securetoken"
	"memoryplanet/platform/servicehttp"
)

type Accounts interface {
	AccountStatus(context.Context, string) (wire.AccountStatus, error)
	SessionActive(context.Context, wire.SessionStatus) error
}

type Server struct {
	Operator       Operator
	Directory      Directory
	Deletions      Deletions
	JournalKeys    securetoken.Keyring
	Profiles       Profiles
	AdminQueries   AdminQueries
	Administration Administration
	Auth           *identity.Service
	Accounts       Accounts
	Signer         *signing.Signer
	Logger         *slog.Logger
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	bff := func(pattern string, handler func(http.ResponseWriter, *http.Request) error) {
		mux.Handle(pattern, identitytls.Permit(s.handle(handler), "web-bff"))
	}
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) })
	// The process-level recovery middleware validates its own database first.
	mux.HandleFunc("GET /health/ready", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) })
	bff("POST /internal/v1/limits/city-search", func(w http.ResponseWriter, r *http.Request) error {
		if err := s.limitIP(r, "city-search", time.Minute, 60); err != nil {
			return err
		}
		w.WriteHeader(204)
		return nil
	})
	bff("POST /internal/v1/auth/register", func(w http.ResponseWriter, r *http.Request) error {
		if err := s.limitIP(r, "register", time.Hour, 20); err != nil {
			return err
		}
		var input identity.Registration
		if err := decode(w, r, &input); err != nil {
			return err
		}
		if err := s.Auth.Register(r.Context(), input); err != nil {
			return err
		}
		return servicehttp.JSON(w, 202, map[string]string{"status": "verification_requested"})
	})
	bff("POST /internal/v1/auth/login", func(w http.ResponseWriter, r *http.Request) error {
		if err := s.limitIP(r, "login", time.Minute, 30); err != nil {
			return err
		}
		var input struct {
			Email    string `json:"email"`
			Password string `json:"password"`
		}
		if err := decode(w, r, &input); err != nil {
			return err
		}
		if err := s.Auth.Limit(
			r.Context(),
			"login:email:"+strings.ToLower(strings.TrimSpace(input.Email)),
			time.Minute,
			10,
		); err != nil {
			return err
		}
		result, err := s.Auth.Login(r.Context(), input.Email, input.Password)
		if err != nil {
			return err
		}
		// The session token stays on this private connection; the BFF sets the same
		// HttpOnly browser cookie as before and excludes token from public JSON.
		return servicehttp.JSON(
			w,
			200,
			map[string]any{
				"user":       result.User,
				"token":      result.Token,
				"csrf_token": result.CSRF,
				"expires_at": result.ExpiresAt,
			},
		)
	})
	bff("POST /internal/v1/auth/session", func(w http.ResponseWriter, r *http.Request) error {
		session, csrf, err := s.authenticate(r)
		if err != nil {
			return err
		}
		return servicehttp.JSON(
			w,
			200,
			map[string]any{
				"user":         session.User,
				"csrf_token":   csrf,
				"expires_at":   session.AbsoluteExpiresAt,
				"session_id":   session.ID,
				"auth_version": session.User.AuthVersion,
			},
		)
	})
	bff("POST /internal/v1/auth/verify-email", func(w http.ResponseWriter, r *http.Request) error {
		if err := s.limitIP(r, "verify", time.Minute, 20); err != nil {
			return err
		}
		var input struct {
			Token    string `json:"token"`
			Password string `json:"password"`
		}
		if err := decode(w, r, &input); err != nil {
			return err
		}
		if err := s.Auth.Verify(r.Context(), input.Token, input.Password); err != nil {
			return err
		}
		w.WriteHeader(204)
		return nil
	})
	for path, purpose := range map[string]string{"resend-verification": "VERIFY_EMAIL", "password-reset-requests": "RESET_PASSWORD"} {
		bff("POST /internal/v1/auth/"+path, func(w http.ResponseWriter, r *http.Request) error {
			if err := s.limitIP(r, "challenge", time.Hour, 20); err != nil {
				return err
			}
			var input struct {
				Email string `json:"email"`
			}
			if err := decode(w, r, &input); err != nil {
				return err
			}
			if err := s.Auth.Limit(
				r.Context(),
				"challenge:email:"+strings.ToLower(strings.TrimSpace(input.Email)),
				time.Hour,
				5,
			); err != nil {
				return err
			}
			if err := s.Auth.RequestChallenge(r.Context(), input.Email, purpose); err != nil {
				return err
			}
			return servicehttp.JSON(w, 202, map[string]string{"status": "email_requested"})
		})
	}
	bff("POST /internal/v1/auth/password-resets", func(w http.ResponseWriter, r *http.Request) error {
		if err := s.limitIP(r, "reset", time.Minute, 10); err != nil {
			return err
		}
		var input struct {
			Token    string `json:"token"`
			Password string `json:"new_password"`
		}
		if err := decode(w, r, &input); err != nil {
			return err
		}
		if err := s.Auth.Reset(r.Context(), input.Token, input.Password); err != nil {
			return err
		}
		w.WriteHeader(204)
		return nil
	})
	bff("POST /internal/v1/auth/logout", func(w http.ResponseWriter, r *http.Request) error {
		session, _, err := s.authenticate(r)
		if err != nil {
			return err
		}
		if err := s.Auth.Logout(r.Context(), session.User.ID, session.ID); err != nil {
			return err
		}
		w.WriteHeader(204)
		return nil
	})
	bff("POST /internal/v1/delegations", func(w http.ResponseWriter, r *http.Request) error {
		session, _, err := s.authenticate(r)
		if err != nil {
			return err
		}
		var input struct {
			Audience string `json:"audience"`
			Scope    string `json:"scope"`
		}
		if err := decode(w, r, &input); err != nil {
			return err
		}
		allowed := map[string]string{
			"memories": "memory:user-command",
			"media":    "media:user-command",
			"archives": "archive:user-command",
			"identity": "account:user-command",
		}
		if session.User.IsAdmin && input.Audience == "media" && input.Scope == "media:account-admin-read" {
			allowed["media"] = input.Scope
		}
		if allowed[input.Audience] != input.Scope || input.Scope == "" {
			return fault.New("operation_not_allowed")
		}
		token, err := s.Signer.Issue(
			session.User.ID,
			session.ID,
			session.User.AuthVersion,
			"web-bff",
			input.Audience,
			input.Scope,
			1,
		)
		if err != nil {
			return err
		}
		return servicehttp.JSON(w, 200, map[string]string{"token": token})
	})
	mux.Handle(
		"GET /internal/v1/keys",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			return servicehttp.JSON(w, 200, s.Signer.PublicSet())
		}), "identity", "memories", "media", "archives", "discovery", "web-bff", "operator"),
	)
	mux.Handle(
		"GET /internal/v1/accounts/{id}/status",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			if _, err := uuid.Parse(r.PathValue("id")); err != nil {
				return fault.New("invalid_request")
			}
			status, err := s.Accounts.AccountStatus(r.Context(), r.PathValue("id"))
			if err != nil {
				return err
			}
			return servicehttp.JSON(w, 200, status)
		}), "memories", "media", "archives", "discovery", "operator"),
	)
	mux.Handle(
		"POST /internal/v1/sessions/check",
		identitytls.Permit(s.handle(func(w http.ResponseWriter, r *http.Request) error {
			var input wire.SessionStatus
			if err := decode(w, r, &input); err != nil {
				return err
			}
			if _, err := uuid.Parse(input.UserID); err != nil {
				return fault.New("invalid_request")
			}
			if _, err := uuid.Parse(input.SessionID); err != nil {
				return fault.New("invalid_request")
			}
			if err := s.Accounts.SessionActive(r.Context(), input); err != nil {
				return err
			}
			w.WriteHeader(204)
			return nil
		}), "memories", "media", "archives", "discovery", "web-bff"),
	)
	s.adminRoutes(mux)
	s.profileRoutes(mux)
	s.deletionRoutes(mux)
	s.directoryRoutes(mux)
	s.adminQueryRoutes(mux)
	s.exchangeRoutes(mux)
	s.operatorRoutes(mux)
	return mux
}

func (s *Server) authenticate(r *http.Request) (identity.Session, string, error) {
	const prefix = "Session "
	if !strings.HasPrefix(r.Header.Get("Authorization"), prefix) {
		return identity.Session{}, "", fault.New("authentication_required")
	}
	return s.Auth.Authenticate(r.Context(), strings.TrimPrefix(r.Header.Get("Authorization"), prefix))
}

func decode(w http.ResponseWriter, r *http.Request, target any) error {
	if err := servicehttp.Decode(w, r, 1<<20, target); err != nil {
		return fault.New("invalid_request")
	}
	return nil
}

func (s *Server) limitIP(r *http.Request, purpose string, window time.Duration, max int) error {
	ip, err := netip.ParseAddr(r.Header.Get("X-Client-IP"))
	if err != nil {
		return fault.New("invalid_request")
	}
	return s.Auth.Limit(r.Context(), purpose+":ip:"+ip.String(), window, max)
}

func (s *Server) handle(next func(http.ResponseWriter, *http.Request) error) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := correlation.With(r.Context(), r.Header.Get("X-Request-ID"))
		w.Header().Set("X-Request-ID", correlation.From(ctx))
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		r = r.WithContext(ctx)
		if err := next(w, r); err != nil {
			code := fault.Code(err)
			status := 500
			switch code {
			case "invalid_request", "invalid_token":
				status = 400
			case "authentication_required", "invalid_credentials":
				status = 401
			case "operation_not_allowed", "email_verification_required", "account_blocked":
				status = 403
			case "resource_not_found":
				status = 404
			case "state_conflict", "idempotency_conflict":
				status = 409
			case "version_conflict":
				status = 412
			case "validation_failed":
				status = 422
			case "rate_limited":
				status = 429
			case "dependency_unavailable":
				status = 503
			}
			if status >= 500 {
				s.Logger.With(diagnostics.Cause(err)).
					Error("identity request failed", "error_code", code, "route", r.Pattern, "request_id", correlation.From(ctx))
			}
			body := map[string]any{"code": code, "status": status}
			var application *fault.Error
			if errors.As(err, &application) && len(application.Fields) > 0 {
				body["field_errors"] = application.Fields
			}
			_ = servicehttp.JSON(w, status, body)
		}
	})
}
