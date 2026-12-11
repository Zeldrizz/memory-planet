package publicapi

import (
	"context"
	"net/http/cookiejar"
	"time"
)

type User struct {
	ID     string `json:"id"`
	Handle string `json:"handle"`
	State  string `json:"state"`
}

type Session struct {
	User    User      `json:"user"`
	CSRF    string    `json:"csrf_token"`
	Expires time.Time `json:"expires_at"`
}

// Authenticate happens before the measured action. A rejected action is never
// replayed automatically after login. Its next scheduled interval may establish
// a new session. One client serializes renewal across its concurrent scenarios.
func (c *Client) Authenticate(ctx context.Context) error {
	c.auth.Lock()
	defer c.auth.Unlock()
	if err := ctx.Err(); err != nil {
		return networkError(ctx, err)
	}
	c.mu.RLock()
	valid := c.session.Expires.After(time.Now().Add(30 * time.Second))
	c.mu.RUnlock()
	if valid {
		return nil
	}
	// A login response is untrusted until its account binding is verified. Use a
	// fresh jar and publish the client/session together only after validation.
	c.mu.RLock()
	candidate := *c.http
	c.mu.RUnlock()
	candidate.Jar, _ = cookiejar.New(nil)
	var session Session
	_, err := c.exchange(ctx, &candidate, "", "POST", "/api/v1/auth/login", map[string]string{
		"email": c.credentials.Email, "password": c.credentials.Password}, &session, Call{})
	if err != nil {
		return err
	}
	if session.User.ID != c.credentials.UserID {
		return &Error{Kind: WrongAccount}
	}
	if (session.User.State != "" && session.User.State != "ACTIVE") || session.CSRF == "" ||
		!session.Expires.After(time.Now().Add(30*time.Second)) {
		return &Error{Kind: InvalidResponse}
	}
	if len(candidate.Jar.Cookies(c.origin)) == 0 {
		return &Error{Kind: InvalidResponse}
	}
	c.mu.Lock()
	c.http = &candidate
	c.session = session
	c.mu.Unlock()
	return nil
}

// CurrentUser exposes only the verified public identity, never credentials,
// cookies or CSRF. Preparation uses the reader's actual current handle.
func (c *Client) CurrentUser() User {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.session.User
}
