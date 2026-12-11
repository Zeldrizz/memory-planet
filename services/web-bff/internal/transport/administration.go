package transport

import (
	"encoding/json"
	"net/http"
	"strings"

	wire "memoryplanet/contracts/administration"
	"memoryplanet/platform/fault"
)

type AdminAccount struct {
	wire.Account
	LimitBytes     int64 `json:"limit_bytes"`
	CommittedBytes int64 `json:"committed_bytes"`
	ReservedBytes  int64 `json:"reserved_bytes"`
	UsesDefault    bool  `json:"uses_default"`
	QuotaVersion   int64 `json:"quota_version"`
}

func (s *Server) admin(w http.ResponseWriter, r *http.Request, session Session) error {
	if !session.User.IsAdmin {
		return fault.New("operation_not_allowed")
	}
	if unsafe(r.Method) {
		return s.adminChange(w, r)
	}
	switch r.URL.Path {
	case "/api/v1/admin/users":
		return s.adminAccounts(w, r)
	case "/api/v1/admin/storage-policy":
		auth, err := s.delegation(r, "media", "media:account-admin-read")
		if err != nil {
			return err
		}
		var out wire.Policy
		if err = s.Clients["media"].JSON(
			r.Context(),
			"GET",
			"/internal/v1/admin/storage-policy",
			auth,
			nil,
			&out,
		); err != nil {
			return err
		}
		etag(w, "admin-policy", "global", out.Version)
		return writeJSON(w, 200, out)
	case "/api/v1/admin/audit":
		out, err := s.Clients["identity"].Request(
			r.Context(),
			"GET",
			"/internal/v1/admin/audit?"+r.URL.RawQuery,
			s.sessionAuthorization(r),
			nil,
			s.headers(r),
		)
		if err != nil {
			return err
		}
		return send(w, out)
	}
	return fault.New("resource_not_found")
}
func (s *Server) adminAccounts(w http.ResponseWriter, r *http.Request) error {
	var page wire.AccountPage
	err := s.Clients["identity"].JSON(
		r.Context(),
		"GET",
		"/internal/v1/admin/users?"+r.URL.RawQuery,
		s.sessionAuthorization(r),
		nil,
		&page,
	)
	if err != nil {
		return err
	}
	if len(page.Items) > 50 {
		return fault.New("dependency_unavailable")
	}
	items := make([]AdminAccount, 0, len(page.Items))
	ids := make([]string, 0, len(page.Items))
	allowed := map[string]bool{}
	for _, item := range page.Items {
		if allowed[item.ID] {
			return fault.New("dependency_unavailable")
		}
		allowed[item.ID] = true
		ids = append(ids, item.ID)
	}
	quotas := map[string]wire.Quota{}
	if len(ids) > 0 {
		auth, err := s.delegation(r, "media", "media:account-admin-read")
		if err != nil {
			return err
		}
		var result struct {
			Items []wire.Quota `json:"items"`
		}
		if err = s.Clients["media"].JSON(
			r.Context(),
			"POST",
			"/internal/v1/quotas:batch",
			auth,
			map[string]any{"ids": ids},
			&result,
		); err != nil {
			return err
		}
		for _, quota := range result.Items {
			if _, duplicate := quotas[quota.OwnerID]; duplicate || !allowed[quota.OwnerID] {
				return fault.New("dependency_unavailable")
			}
			quotas[quota.OwnerID] = quota
		}
	}
	for _, account := range page.Items {
		quota, ok := quotas[account.ID]
		// The baseline LEFT JOIN has no quota for an unverified/deleted account.
		// An active account must have completed provisioning; absence is an error.
		if !ok {
			if account.State == "ACTIVE" {
				return fault.New("dependency_unavailable")
			}
			quota.UsesDefault = true
			quota.Version = 1
		}
		if account.State == "PROVISIONING" {
			account.State = "PENDING_VERIFICATION"
		}
		items = append(
			items,
			AdminAccount{
				Account:        account,
				LimitBytes:     quota.LimitBytes,
				CommittedBytes: quota.CommittedBytes,
				ReservedBytes:  quota.ReservedBytes,
				UsesDefault:    quota.UsesDefault,
				QuotaVersion:   quota.Version,
			},
		)
	}
	return writeJSON(w, 200, struct {
		Items      []AdminAccount `json:"items"`
		NextCursor string         `json:"next_cursor,omitempty"`
	}{items, page.NextCursor})
}
func adminInput(w http.ResponseWriter, r *http.Request) (wire.Change, string, string, string, error) {
	var change wire.Change
	kind, id, action := "admin-user", r.PathValue("id"), ""
	switch {
	case r.URL.Path == "/api/v1/admin/storage-policy":
		var in struct {
			Limit  *int64 `json:"limit_bytes"`
			All    bool   `json:"apply_to_all"`
			Reason string `json:"reason"`
		}
		if err := decode(w, r, &in); err != nil {
			return change, "", "", "", err
		}
		if in.Limit == nil {
			return change, "", "", "", fault.New("invalid_request")
		}
		change = wire.Change{LimitBytes: *in.Limit, ApplyToAll: in.All, Reason: in.Reason}
		kind, id, action = "admin-policy", "global", "quota.default"
	case strings.HasSuffix(r.URL.Path, "/quota"):
		var in struct {
			Limit   *int64 `json:"limit_bytes"`
			Default bool   `json:"use_default"`
			Reason  string `json:"reason"`
		}
		if err := decode(w, r, &in); err != nil {
			return change, "", "", "", err
		}
		if in.Default == (in.Limit != nil) {
			return change, "", "", "", fault.New("invalid_request")
		}
		change.UseDefault, change.Reason = in.Default, in.Reason
		if in.Limit != nil {
			change.LimitBytes = *in.Limit
		}
		kind, action = "admin-quota", "quota.override"
	case strings.HasSuffix(r.URL.Path, "/block"):
		var in struct {
			Blocked *bool  `json:"blocked"`
			Reason  string `json:"reason"`
		}
		if err := decode(w, r, &in); err != nil {
			return change, "", "", "", err
		}
		if in.Blocked == nil {
			return change, "", "", "", fault.New("invalid_request")
		}
		change.Blocked, change.Reason = *in.Blocked, in.Reason
		action = "account.block"
	case strings.HasSuffix(r.URL.Path, "/revoke-sessions"):
		var in struct {
			Reason string `json:"reason"`
		}
		if err := decode(w, r, &in); err != nil {
			return change, "", "", "", err
		}
		change.Reason = in.Reason
		action = "account.revoke_sessions"
	default:
		return change, "", "", "", fault.New("resource_not_found")
	}
	if id != "global" {
		if _, err := resourceID(id); err != nil {
			return change, "", "", "", err
		}
	}
	return change, kind, id, action, nil
}
func (s *Server) adminChange(w http.ResponseWriter, r *http.Request) error {
	change, kind, id, action, err := adminInput(w, r)
	if err != nil {
		return err
	}
	v, err := version(r, kind, id)
	if err != nil {
		return err
	}
	cmd, err := command(r, change)
	if err != nil {
		return err
	}
	target := id
	if id == "global" {
		target = ""
	}
	input := wire.Command{
		RouteScope:      cmd.Scope,
		IdempotencyKey:  cmd.Key,
		RequestHash:     cmd.Hash,
		Action:          action,
		TargetID:        target,
		ExpectedVersion: v,
		Change:          change,
	}
	var admission wire.Admission
	auth := s.sessionAuthorization(r)
	if err = s.Clients["identity"].JSON(
		r.Context(),
		"POST",
		"/internal/v1/admin/commands",
		auth,
		input,
		&admission,
	); err != nil {
		return err
	}
	if admission.State == "ACCEPTED" && (action == "quota.default" || action == "quota.override") {
		var submission wire.QuotaSubmission
		if err = s.Clients["media"].JSON(
			r.Context(),
			"POST",
			"/internal/v1/admin/quota-commands",
			"",
			wire.CommandReference{
				ActorID:     admission.Command.ActorID,
				ID:          admission.ID,
				BindingHash: admission.BindingHash,
			},
			&submission,
		); err != nil {
			return err
		}
		ref := wire.CommandReference{ActorID: admission.Command.ActorID, ID: admission.ID, BindingHash: admission.BindingHash}
		if !submission.ValidFor(ref) {
			return fault.New("dependency_unavailable")
		}
	}
	// Public success waits for the canonical Identity ledger for both account
	// and quota commands, including retries after an unknown result.
	for admission.State == "ACCEPTED" {
		if err = waitTick(r.Context()); err != nil {
			return err
		}
		if err = s.Clients["identity"].JSON(
			r.Context(),
			"GET",
			"/internal/v1/admin/commands/"+admission.ID,
			auth,
			nil,
			&admission,
		); err != nil {
			return err
		}
	}
	if admission.State == "FAILED" {
		var failure struct {
			Code string `json:"code"`
		}
		if json.Unmarshal(admission.Result, &failure) != nil || failure.Code == "" {
			return fault.New("dependency_unavailable")
		}
		return fault.New(failure.Code)
	}
	if admission.State != "SUCCEEDED" || !json.Valid(admission.Result) {
		return fault.New("dependency_unavailable")
	}
	return writeJSON(w, 200, admission.Result)
}
