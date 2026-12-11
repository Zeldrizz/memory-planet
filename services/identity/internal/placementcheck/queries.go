package placementcheck

import (
	"fmt"
	"strings"
)

type query struct {
	name, source, target string
}

var directoryChecks = [...]query{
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

// PostgreSQL hashes the imported values before returning them. Sorting by
// this hash gives the same order on both sides, independent of the snapshot's
// row order. The caller only keeps one accumulator per table and shard.
func placementQueries() []query {
	tables := legacyTables()
	checks := make([]query, 0, len(tables)+len(directoryChecks))
	for _, table := range tables {
		keys := make([]string, len(table.columns))
		for i, column := range table.columns {
			keys[i] = "p.row_data->'" + column + "'"
		}
		kind := "owner"
		if table.bucket {
			kind = "digest-bucket"
		}
		hashSQL := fmt.Sprintf(`SELECT '%s',p.route_key,NULL::bytea,
			sha256(convert_to(jsonb_build_array(%s)::text,'UTF8')) AS row_hash
			FROM (%%s) AS p(route_key,row_data)
			ORDER BY row_hash`, kind, strings.Join(keys, ","))
		checks = append(checks, query{
			name:   strings.ReplaceAll(table.name, "_", " "),
			source: fmt.Sprintf(hashSQL, table.rows(table.projection)),
			target: fmt.Sprintf(hashSQL, table.rows(table.targetProjection)),
		})
	}
	return append(checks, directoryChecks[:]...)
}
