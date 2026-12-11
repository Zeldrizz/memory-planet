package placementcheck

import (
	"strings"

	"memoryplanet/platform/shardstage"
)

type importTable struct {
	schema, name, owner string
	key, columns        []string
	projection          string
	targetProjection    string
	bucket              bool
	identity            bool
}

func table(name, owner, key, columns string) importTable {
	return importTable{schema: "app", name: name, owner: owner, key: strings.Fields(key), columns: strings.Fields(columns)}
}

func (t importTable) definition() shardstage.Table {
	return shardstage.Table{Schema: t.schema, Name: t.name, Key: t.key, Columns: t.columns, OverrideIdentity: t.identity}
}

func (t importTable) qualified() string { return t.definition().Qualified() }

// Rows return a routing key and the row payload, including any transformation
// needed to interpret the frozen source.
func (t importTable) rows(projection string) string {
	if projection != "" {
		return projection
	}
	return "SELECT r." + t.owner + "::text,to_jsonb(r) FROM (SELECT " +
		strings.Join(t.columns, ",") + " FROM " + t.qualified() + ") AS r"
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
