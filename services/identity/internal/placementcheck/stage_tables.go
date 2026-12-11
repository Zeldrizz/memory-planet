package placementcheck

import (
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
)

type importTable struct {
	schema, name, owner string
	key, columns        []string
	projection          string
	bucket              bool
	identity            bool
}

func table(name, owner, key, columns string) importTable {
	return importTable{schema: "app", name: name, owner: owner, key: strings.Fields(key), columns: strings.Fields(columns)}
}

func (t importTable) qualified() string {
	return pgx.Identifier{t.schema, t.name}.Sanitize()
}

// A retry must match every transferred column, including null values. Only
// fixed schema identifiers are interpolated; records are bound as JSONB.
func (t importTable) statements() (insert, compare string) {
	names := strings.Join(t.columns, ",")
	input := "jsonb_populate_recordset(NULL::" + t.qualified() + ",$1::jsonb) AS source"
	overriding := ""
	if t.identity {
		overriding = " OVERRIDING SYSTEM VALUE"
	}
	insert = fmt.Sprintf("INSERT INTO %s (%s)%s SELECT %s FROM %s ON CONFLICT DO NOTHING",
		t.qualified(), names, overriding, names, input)
	keys := make([]string, len(t.key))
	for i, key := range t.key {
		keys[i] = "target." + key + "=source." + key
	}
	actual, expected := make([]string, len(t.columns)), make([]string, len(t.columns))
	for i, name := range t.columns {
		actual[i], expected[i] = "target."+name, "source."+name
	}
	compare = fmt.Sprintf("SELECT count(*) FROM %s JOIN %s AS target ON %s WHERE (%s) IS NOT DISTINCT FROM (%s)",
		input, t.qualified(), strings.Join(keys, " AND "), strings.Join(actual, ","), strings.Join(expected, ","))
	return insert, compare
}

var accountTables = []importTable{
	table("users", "id", "id", `
		id email_normalized handle display_name locale display_timezone state email_verified_at auth_version
		version created_at updated_at deleted_at avatar map_preferences blocked_at provisioned_at generation`),
	table("user_credentials", "user_id", "user_id", "user_id password_hash password_changed_at version"),
	table("sessions", "user_id", "id", `
		id user_id token_hash csrf_key_id auth_version created_at last_seen_at idle_expires_at absolute_expires_at revoked_at`),
	table("email_tokens", "user_id", "id", `
		id user_id purpose token_hash email_snapshot auth_version_at_issue created_at expires_at consumed_at invalidated_at`),
	table("account_administrators", "user_id", "user_id", "user_id granted_at principal"),
	table("account_provisioning", "owner_id", "id", `
		id owner_id generation memories_done media_done state attempts available_at lease_token lease_until created_at completed_at`),
}

var tokenLocator = table("legacy_token_locators", "", "purpose token_hash", "purpose token_hash owner_id")
var principalLocator = table("login_directory", "", "kind login", "kind login owner_id command_id state")
var ownerReceipt = table("account_registration_receipts", "", "owner_id", "owner_id command_id payload_hash coordinator_bucket")
var registrationParticipant = table("registration_participants", "", "command_id role", `
	command_id role owner_id recovery_epoch payload_hash coordinator_bucket bucket decision`)
var registrationWorkflow = table("registration_workflows", "", "id", `
	id owner_id recovery_epoch payload_hash coordinator_bucket owner_bucket handle_bucket
	decision completed available_at created_at completed_at`)
