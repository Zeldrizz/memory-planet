package placementcheck

type query struct {
	name, source, target string
}

// PostgreSQL hashes a row before returning it. Large snapshots need one
// accumulator per table and shard, independent of the number of users.
var checks = [...]query{
	ownerRows("users", "id", "id", "to_jsonb(t)-'owner_bucket'-'admin_search'"),
	ownerRows("user_credentials", "user_id", "user_id", "to_jsonb(t)"),
	ownerRows("sessions", "user_id", "id", "to_jsonb(t)"),
	ownerRows("email_tokens", "user_id", "id", "to_jsonb(t)"),
	ownerRows("account_administrators", "user_id", "user_id", "to_jsonb(t)"),
	{
		name: "login directory",
		source: `SELECT kind,login,NULL::bytea,
			sha256(convert_to(jsonb_build_array(kind,login,owner_id,'ACTIVE')::text,'UTF8'))
			FROM (
				SELECT 'email' AS kind,email_normalized AS login,id AS owner_id
				FROM app.users WHERE email_normalized IS NOT NULL
				UNION ALL
				SELECT 'handle',handle,id FROM app.users WHERE handle IS NOT NULL
			) AS principals
			ORDER BY kind COLLATE "C",login COLLATE "C"`,
		target: `SELECT kind,login,NULL::bytea,
			sha256(convert_to(jsonb_build_array(kind,login,owner_id,state)::text,'UTF8'))
			FROM app.login_directory
			ORDER BY kind COLLATE "C",login COLLATE "C"`,
	},
	{
		name: "legacy token locators",
		source: `SELECT purpose,'',token_hash,
			sha256(convert_to(jsonb_build_array(purpose,token_hash,owner_id)::text,'UTF8'))
			FROM (
				SELECT 'SESSION' AS purpose,token_hash,user_id AS owner_id FROM app.sessions
				UNION ALL
				SELECT purpose,token_hash,user_id FROM app.email_tokens
			) AS tokens
			ORDER BY purpose COLLATE "C",token_hash`,
		target: `SELECT purpose,'',token_hash,
			sha256(convert_to(jsonb_build_array(purpose,token_hash,owner_id)::text,'UTF8'))
			FROM app.legacy_token_locators
			ORDER BY purpose COLLATE "C",token_hash`,
	},
}
