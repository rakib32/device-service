// Package migrations embeds the SQL schema migrations into the binary.
package migrations

import "embed"

// Postgres holds the golang-migrate files for PostgreSQL under "postgres/".
//
//go:embed postgres/*.sql
var Postgres embed.FS

// PostgresDir is the directory inside Postgres that holds the migration files.
const PostgresDir = "postgres"
