package transport

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"

	commandwire "memoryplanet/contracts/command"
	"memoryplanet/platform/fault"
)

// These are public wire representations, not identity domain objects.
type MapPreferences struct {
	Simplified   bool   `json:"simplified"`
	Labels       string `json:"labels"`
	RememberView bool   `json:"remember_view"`
}
type User struct {
	IsAdmin        bool           `json:"is_admin"`
	Avatar         string         `json:"avatar"`
	MapPreferences MapPreferences `json:"map_preferences"`
	ID             string         `json:"id"`
	Email          string         `json:"email,omitempty"`
	Handle         string         `json:"handle"`
	DisplayName    string         `json:"display_name"`
	Locale         string         `json:"locale"`
	Timezone       string         `json:"display_timezone"`
	State          string         `json:"state,omitempty"`
	Version        int64          `json:"version"`
	CreatedAt      time.Time      `json:"created_at"`
}
type Session struct {
	User        User      `json:"user"`
	CSRF        string    `json:"csrf_token"`
	ExpiresAt   time.Time `json:"expires_at"`
	ID          string    `json:"session_id"`
	AuthVersion int64     `json:"auth_version"`
}
type ProfileChange struct {
	Name           *string         `json:"display_name"`
	Locale         *string         `json:"locale"`
	Zone           *string         `json:"display_timezone"`
	Avatar         *string         `json:"avatar"`
	MapPreferences *MapPreferences `json:"map_preferences"`
}

func (s *Server) sessionAuthorization(r *http.Request) string {
	cookie, err := r.Cookie(s.Config.CookieName)
	if err != nil || len(cookie.Value) > 512 {
		return ""
	}
	return "Session " + cookie.Value
}
func (s *Server) session(r *http.Request) (Session, error) {
	var out Session
	auth := s.sessionAuthorization(r)
	if auth == "" {
		return out, fault.New("authentication_required")
	}
	err := s.Clients["identity"].JSON(r.Context(), "POST", "/internal/v1/auth/session", auth, nil, &out)
	return out, err
}
func (s *Server) delegation(r *http.Request, owner, scope string) (string, error) {
	if scope == "" {
		scope = map[string]string{"memories": "memory:user-command", "media": "media:user-command", "archives": "archive:user-command"}[owner]
	}
	if scope == "" {
		return "", fault.New("operation_not_allowed")
	}
	var out struct {
		Token string `json:"token"`
	}
	err := s.Clients["identity"].JSON(
		r.Context(),
		"POST",
		"/internal/v1/delegations",
		s.sessionAuthorization(r),
		map[string]string{"audience": owner, "scope": scope},
		&out,
	)
	if err != nil {
		return "", err
	}
	if out.Token == "" {
		return "", fault.New("dependency_unavailable")
	}
	return "Bearer " + out.Token, nil
}
func (s *Server) clearCookie(w http.ResponseWriter) {
	http.SetCookie(
		w,
		&http.Cookie{
			Name:     s.Config.CookieName,
			Path:     "/",
			HttpOnly: true,
			Secure:   s.Config.SecureCookies,
			SameSite: http.SameSiteLaxMode,
			MaxAge:   -1,
		},
	)
}
func publicSession(w http.ResponseWriter, session Session) error {
	return writeJSON(w, 200, struct {
		User      User      `json:"user"`
		CSRF      string    `json:"csrf_token"`
		ExpiresAt time.Time `json:"expires_at"`
	}{session.User, session.CSRF, session.ExpiresAt})
}
func (s *Server) account(w http.ResponseWriter, r *http.Request, session Session, route Route) error {
	switch route.Path {
	case "/api/v1/auth/login":
		return s.login(w, r)
	case "/api/v1/auth/session":
		return publicSession(w, session)
	case "/api/v1/auth/logout":
		return s.logout(w, r)
	case "/api/v1/me":
		if r.Method == "GET" {
			etag(w, "user", session.User.ID, session.User.Version)
			return writeJSON(w, 200, session.User)
		}
		return s.profile(w, r, session)
	case "/api/v1/me/deletion":
		return s.deleteAccount(w, r, session)
	}
	var data []byte
	var err error
	if route.Body {
		data, err = readJSON(w, r)
		if err != nil {
			return err
		}
	}
	path := "/internal/v1" + strings.TrimPrefix(r.URL.EscapedPath(), "/api/v1")
	if r.URL.RawQuery != "" {
		path += "?" + r.URL.RawQuery
	}
	out, err := s.Clients["identity"].Request(
		r.Context(),
		r.Method,
		path,
		s.sessionAuthorization(r),
		data,
		s.headers(r),
	)
	if err != nil {
		return err
	}
	if route.Path == "/api/v1/auth/logout-all" || route.Path == "/api/v1/me/password" ||
		(r.Method == "DELETE" && route.Path == "/api/v1/me/sessions/{id}" && session.ID == r.PathValue("id")) {
		s.clearCookie(w)
	}
	return send(w, out)
}
func (s *Server) login(w http.ResponseWriter, r *http.Request) error {
	data, err := readJSON(w, r)
	if err != nil {
		return err
	}
	out, err := s.Clients["identity"].Request(
		r.Context(),
		"POST",
		"/internal/v1/auth/login",
		"",
		data,
		s.headers(r),
	)
	if err != nil {
		return err
	}
	var result struct {
		User      User      `json:"user"`
		Token     string    `json:"token"`
		CSRF      string    `json:"csrf_token"`
		ExpiresAt time.Time `json:"expires_at"`
	}
	if json.Unmarshal(out.Body, &result) != nil || result.Token == "" || result.CSRF == "" {
		return fault.New("dependency_unavailable")
	}
	cookie := &http.Cookie{
		Name:     s.Config.CookieName,
		Value:    result.Token,
		Path:     "/",
		HttpOnly: true,
		Secure:   s.Config.SecureCookies,
		SameSite: http.SameSiteLaxMode,
		Expires:  result.ExpiresAt,
	}
	if cookie.Valid() != nil {
		return fault.New("dependency_unavailable")
	}
	http.SetCookie(w, cookie)
	return publicSession(w, Session{User: result.User, CSRF: result.CSRF, ExpiresAt: result.ExpiresAt})
}
func (s *Server) logout(w http.ResponseWriter, r *http.Request) error {
	session, err := s.session(r)
	if fault.Code(err) == "authentication_required" {
		s.clearCookie(w)
		return writeJSON(w, 204, nil)
	}
	if err != nil {
		return err
	}
	if !equalCSRF(session.CSRF, r.Header.Get("X-CSRF-Token")) {
		return fault.New("csrf_failed")
	}
	if err = s.Clients["identity"].JSON(
		r.Context(),
		"POST",
		"/internal/v1/auth/logout",
		s.sessionAuthorization(r),
		nil,
		nil,
	); err != nil {
		return err
	}
	s.clearCookie(w)
	return writeJSON(w, 204, nil)
}
func (s *Server) profile(w http.ResponseWriter, r *http.Request, session Session) error {
	v, err := version(r, "user", session.User.ID)
	if err != nil {
		return err
	}
	var in ProfileChange
	if err = decode(w, r, &in); err != nil {
		return err
	}
	cmd, err := command(r, in)
	if err != nil {
		return err
	}
	input := struct {
		Command commandwire.Metadata `json:"command"`
		Version int64                `json:"version"`
		Change  ProfileChange        `json:"change"`
	}{cmd, v, in}
	var out User
	if err = s.Clients["identity"].JSON(
		r.Context(),
		"PATCH",
		"/internal/v1/me",
		s.sessionAuthorization(r),
		input,
		&out,
	); err != nil {
		return err
	}
	etag(w, "user", out.ID, out.Version)
	return writeJSON(w, 200, out)
}
func (s *Server) deleteAccount(w http.ResponseWriter, r *http.Request, session Session) error {
	v, err := version(r, "user", session.User.ID)
	if err != nil {
		return err
	}
	var in struct {
		Password     string `json:"current_password"`
		Confirmation string `json:"confirmation"`
	}
	if err = decode(w, r, &in); err != nil {
		return err
	}
	// Passwords must never be included in persisted fast idempotency hashes.
	cmd, err := command(
		r,
		map[string]any{"confirmation": in.Confirmation, "auth_version": session.AuthVersion},
	)
	if err != nil {
		return err
	}
	input := struct {
		Command      commandwire.Metadata `json:"command"`
		Version      int64                `json:"version"`
		Password     string               `json:"current_password"`
		Confirmation string               `json:"confirmation"`
	}{cmd, v, in.Password, in.Confirmation}
	var out json.RawMessage
	if err = s.Clients["identity"].JSON(
		r.Context(),
		"POST",
		"/internal/v1/me/deletion",
		s.sessionAuthorization(r),
		input,
		&out,
	); err != nil {
		return err
	}
	var operation struct {
		OperationID string `json:"operation_id"`
	}
	if json.Unmarshal(out, &operation) != nil || operation.OperationID == "" {
		return fault.New("dependency_unavailable")
	}
	w.Header().Set("Location", "/api/v1/operations/"+operation.OperationID+"?owner=identity")
	s.clearCookie(w)
	return writeJSON(w, 202, out)
}
