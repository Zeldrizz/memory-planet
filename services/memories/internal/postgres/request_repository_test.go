package postgres_test

import (
	"memoryplanet/memories/internal/postgres"
	"memoryplanet/memories/internal/transport"
)

// Compilation must prove the whole public persistence boundary, not a subset
// embedded beside a fallback Store or unimplemented methods.
var _ transport.Repository = (*postgres.RequestRepository)(nil)
