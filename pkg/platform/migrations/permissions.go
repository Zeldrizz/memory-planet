package migrations

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// RuntimePolicy belongs to the service, not the shared migration framework.
// Every relation and function in its owned schemas must be explicitly classified.
// pg_dump --no-privileges deliberately does not carry deployment-specific ACLs.
type RuntimePolicy struct {
	Schemas         []string
	ReadWrite       []string
	ReadOnly        []string
	Denied          []string
	Sequences       []string
	Execute         []string
	DeniedFunctions []string
}

type permissionObject struct {
	name, kind, owner, sqlName string
	oid                        uint32
}

func (p RuntimePolicy) relations() (map[string]string, error) {
	out := map[string]string{}
	for mode, names := range map[string][]string{"rw": p.ReadWrite, "r": p.ReadOnly, "none": p.Denied, "sequence": p.Sequences} {
		for _, name := range names {
			parts := strings.Split(name, ".")
			if len(parts) != 2 || !serviceName.MatchString(parts[0]) || !serviceName.MatchString(parts[1]) ||
				out[name] != "" {
				return nil, errors.New("invalid runtime relation policy")
			}
			out[name] = mode
		}
	}
	return out, nil
}

func (p RuntimePolicy) functions() (map[string]bool, error) {
	out := map[string]bool{}
	for allowed, names := range map[bool][]string{true: p.Execute, false: p.DeniedFunctions} {
		for _, name := range names {
			if _, ok := out[name]; ok || !strings.Contains(name, "(") {
				return nil, errors.New("invalid runtime function policy")
			}
			out[name] = allowed
		}
	}
	return out, nil
}

// lockDefaults runs before DDL: an unclassified new relation never inherits
// write privileges from an old bootstrap configuration, even if migration fails.
func (p RuntimePolicy) lockDefaults(ctx context.Context, conn *pgx.Conn, service string) error {
	for _, schema := range p.Schemas {
		if !serviceName.MatchString(schema) {
			return errors.New("invalid runtime schema policy")
		}
		var exists bool
		if err := conn.QueryRow(ctx, `SELECT EXISTS(SELECT FROM pg_namespace WHERE nspname=$1)`, schema).
			Scan(&exists); err != nil {
			return err
		}
		if !exists {
			continue
		}
		for _, kind := range []string{"TABLES", "SEQUENCES", "FUNCTIONS"} {
			sql := "ALTER DEFAULT PRIVILEGES FOR ROLE " + pgx.Identifier{
				"mp_" + service + "_owner",
			}.Sanitize() + " IN SCHEMA " + pgx.Identifier{
				schema,
			}.Sanitize() + " REVOKE ALL ON " + kind + " FROM PUBLIC, " + pgx.Identifier{
				"mp_" + service + "_runtime",
			}.Sanitize()
			if _, err := conn.Exec(ctx, sql); err != nil {
				return err
			}
		}
	}
	// The built-in PUBLIC EXECUTE default is global; schema-level REVOKE cannot
	// remove it. Owner functions receive only the explicit grants below.
	_, err := conn.Exec(ctx, "ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC")
	return err
}

func (p RuntimePolicy) inventory(
	ctx context.Context,
	tx pgx.Tx,
	service string,
) ([]permissionObject, []permissionObject, error) {
	owner := "mp_" + service + "_owner"
	var databaseOwner string
	if err := tx.QueryRow(ctx, `SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname=current_database()`).
		Scan(&databaseOwner); err != nil {
		return nil, nil, err
	}
	if databaseOwner != owner {
		return nil, nil, errors.New("runtime policy database owner mismatch")
	}
	for _, schema := range p.Schemas {
		var actual string
		if err := tx.QueryRow(ctx, `SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname=$1`, schema).
			Scan(&actual); err != nil {
			return nil, nil, err
		}
		if actual != owner {
			return nil, nil, errors.New("runtime policy schema owner mismatch")
		}
	}
	rows, err := tx.Query(
		ctx,
		`SELECT n.nspname||'.'||c.relname,c.relkind::text,pg_get_userbyid(c.relowner),format('%I.%I',n.nspname,c.relname)
 FROM pg_class c JOIN pg_namespace n ON c.relnamespace=n.oid WHERE n.nspname=ANY($1) AND c.relkind IN ('r','p','v','m','f','S') ORDER BY 1`,
		p.Schemas,
	)
	if err != nil {
		return nil, nil, err
	}
	var relations []permissionObject
	for rows.Next() {
		var r permissionObject
		if err := rows.Scan(&r.name, &r.kind, &r.owner, &r.sqlName); err != nil {
			rows.Close()
			return nil, nil, err
		}
		relations = append(relations, r)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, nil, err
	}
	rows, err = tx.Query(
		ctx,
		`SELECT p.oid,n.nspname||'.'||p.proname||'('||pg_get_function_identity_arguments(p.oid)||')',pg_get_userbyid(p.proowner),format('%I.%I(%s)',n.nspname,p.proname,pg_get_function_identity_arguments(p.oid)) FROM pg_proc p JOIN pg_namespace n ON p.pronamespace=n.oid WHERE n.nspname=ANY($1) ORDER BY 1`,
		p.Schemas,
	)
	if err != nil {
		return nil, nil, err
	}
	var functions []permissionObject
	for rows.Next() {
		var f permissionObject
		if err := rows.Scan(&f.oid, &f.name, &f.owner, &f.sqlName); err != nil {
			rows.Close()
			return nil, nil, err
		}
		functions = append(functions, f)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, nil, err
	}
	expected, err := p.relations()
	if err != nil {
		return nil, nil, err
	}
	funcs, err := p.functions()
	if err != nil {
		return nil, nil, err
	}
	if len(expected) != len(relations) || len(funcs) != len(functions) {
		return nil, nil, errors.New("runtime policy inventory differs from schema")
	}
	for _, r := range relations {
		mode, ok := expected[r.name]
		if !ok || r.owner != owner || (r.kind == "S") != (mode == "sequence") {
			return nil, nil, fmt.Errorf("unclassified runtime relation: %s", r.name)
		}
	}
	for _, f := range functions {
		if _, ok := funcs[f.name]; !ok || f.owner != owner {
			return nil, nil, fmt.Errorf("unclassified runtime function: %s", f.name)
		}
	}
	return relations, functions, nil
}

func (p RuntimePolicy) reconcile(ctx context.Context, conn *pgx.Conn, service string) error {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_ = tx.Rollback(cleanup)
	}()
	relations, functions, err := p.inventory(ctx, tx, service)
	if err != nil {
		return err
	}
	role := pgx.Identifier{"mp_" + service + "_runtime"}.Sanitize()
	for _, schema := range p.Schemas {
		name := pgx.Identifier{schema}.Sanitize()
		if _, err := tx.Exec(
			ctx,
			"REVOKE ALL ON SCHEMA "+name+" FROM PUBLIC, "+role+"; GRANT USAGE ON SCHEMA "+name+" TO "+role,
		); err != nil {
			return err
		}
	}
	expected, _ := p.relations()
	for _, r := range relations {
		kind := "TABLE"
		if r.kind == "S" {
			kind = "SEQUENCE"
		}
		if _, err := tx.Exec(ctx, "REVOKE ALL ON "+kind+" "+r.sqlName+" FROM PUBLIC, "+role); err != nil {
			return err
		}
		if r.kind != "S" {
			var columns string
			if err := tx.QueryRow(ctx, `SELECT string_agg(quote_ident(attname),',' ORDER BY attnum) FROM pg_attribute WHERE attrelid=$1::regclass AND attnum>0 AND NOT attisdropped`, r.sqlName).
				Scan(&columns); err != nil {
				return err
			}
			// Table REVOKE does not remove explicit column grants.
			if _, err := tx.Exec(
				ctx,
				"REVOKE SELECT ("+columns+"), INSERT ("+columns+"), UPDATE ("+columns+"), REFERENCES ("+columns+") ON TABLE "+r.sqlName+" FROM PUBLIC, "+role,
			); err != nil {
				return err
			}
		}
		permission := map[string]string{"rw": "SELECT, INSERT, UPDATE, DELETE", "r": "SELECT", "sequence": "USAGE, SELECT"}[expected[r.name]]
		if permission != "" {
			if _, err := tx.Exec(ctx, "GRANT "+permission+" ON "+kind+" "+r.sqlName+" TO "+role); err != nil {
				return err
			}
		}
	}
	funcs, _ := p.functions()
	for _, f := range functions {
		if _, err := tx.Exec(ctx, "REVOKE ALL ON FUNCTION "+f.sqlName+" FROM PUBLIC, "+role); err != nil {
			return err
		}
		if funcs[f.name] {
			if _, err := tx.Exec(ctx, "GRANT EXECUTE ON FUNCTION "+f.sqlName+" TO "+role); err != nil {
				return err
			}
		}
	}
	if err := p.Verify(ctx, tx, service); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Verify checks effective privileges, including inherited/PUBLIC grants. It does
// not repair or open a database; restore activation must fail if ACLs drifted.
func (p RuntimePolicy) Verify(ctx context.Context, tx pgx.Tx, service string) error {
	relations, functions, err := p.inventory(ctx, tx, service)
	if err != nil {
		return err
	}
	role := "mp_" + service + "_runtime"
	var unsafe bool
	if err := tx.QueryRow(ctx, `SELECT rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls OR pg_has_role(oid,$2,'MEMBER') FROM pg_roles WHERE rolname=$1`, role, "mp_"+service+"_owner").
		Scan(&unsafe); err != nil {
		return err
	}
	if unsafe {
		return errors.New("runtime role has owner or elevated privileges")
	}
	for _, schema := range p.Schemas {
		var usage, create bool
		if err := tx.QueryRow(ctx, `SELECT has_schema_privilege($1,$2,'USAGE'),has_schema_privilege($1,$2,'CREATE')`, role, schema).
			Scan(&usage, &create); err != nil {
			return err
		}
		if !usage || create {
			return errors.New("runtime schema privileges differ from policy")
		}
	}
	expected, _ := p.relations()
	for _, r := range relations {
		mode := expected[r.name]
		privileges := []string{"SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER"}
		function := "has_table_privilege"
		if r.kind == "S" {
			privileges = []string{"USAGE", "SELECT", "UPDATE"}
			function = "has_sequence_privilege"
		}
		for _, privilege := range privileges {
			wanted := mode == "rw" &&
				(privilege == "SELECT" || privilege == "INSERT" || privilege == "UPDATE" || privilege == "DELETE") ||
				mode == "r" && privilege == "SELECT" ||
				mode == "sequence" && privilege != "UPDATE"
			var actual bool
			if err := tx.QueryRow(ctx, "SELECT "+function+"($1,$2,$3)", role, r.sqlName, privilege).
				Scan(&actual); err != nil {
				return err
			}
			if r.kind != "S" &&
				(privilege == "SELECT" || privilege == "INSERT" || privilege == "UPDATE" || privilege == "REFERENCES") {
				var column bool
				if err := tx.QueryRow(ctx, `SELECT has_any_column_privilege($1,$2,$3)`, role, r.sqlName, privilege).
					Scan(&column); err != nil {
					return err
				}
				actual = actual || column
			}
			if actual != wanted {
				return fmt.Errorf("runtime permission differs: %s %s", r.name, privilege)
			}
		}
	}
	funcs, _ := p.functions()
	for _, f := range functions {
		var actual bool
		if err := tx.QueryRow(ctx, `SELECT has_function_privilege($1,$2::oid,'EXECUTE')`, role, f.oid).
			Scan(&actual); err != nil {
			return err
		}
		if actual != funcs[f.name] {
			return fmt.Errorf("runtime function permission differs: %s", f.name)
		}
	}
	return nil
}
