package main

import (
	"memoryplanet/identity/internal/identity"
	"memoryplanet/identity/internal/postgres"
	"memoryplanet/identity/internal/transport"
)

// A runtime must supply the complete HTTP surface; selecting a sharded store
// must not leave a handler wired to nil or silently keep one local database.
type apiRepository interface {
	identity.Repository
	transport.Accounts
	transport.Profiles
	transport.Directory
	transport.Deletions
	transport.Administration
	transport.AdminQueries
	transport.Operator
}

var _ apiRepository = (*postgres.Store)(nil)
var _ apiRepository = (*postgres.RoutedRepository)(nil)
