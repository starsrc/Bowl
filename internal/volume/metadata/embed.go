package metadata

import "embed"

//go:embed sql/migrations/*.sql
var migrationsFS embed.FS
