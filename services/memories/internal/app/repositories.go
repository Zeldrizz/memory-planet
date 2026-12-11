// Package app composes the owner-aware Memories application. SQL selection
// stays in the persistence adapters; no default database is available here.
package app

import (
	"memoryplanet/memories/internal/access"
	"memoryplanet/memories/internal/postgres"
	security "memoryplanet/platform/securetoken"
	"memoryplanet/platform/shards"
)

type Repositories struct {
	Router         *shards.Router
	Requests       *postgres.RoutedRepository
	Reads          *postgres.RoutedReads
	Projections    *postgres.RoutedProjections
	Owners         *postgres.RoutedOwnerServices
	Uploads        *postgres.RoutedUploads
	Economy        *postgres.RoutedEconomy
	Actions        *postgres.RoutedAttachmentActions
	Attachments    *postgres.RoutedAttachments
	Archives       *postgres.RoutedArchives
	Jobs           *postgres.RoutedJobs
	Trash          *postgres.RoutedTrash
	ResourceOwners *postgres.ResourceOwners
}

func NewRepositories(router *shards.Router, directory access.Directory, journal security.Keyring) (*Repositories, error) {
	r := &Repositories{Router: router}
	var err error
	if r.Requests, err = postgres.NewRoutedRepository(router, directory, journal); err != nil {
		return nil, err
	}
	if r.Reads, err = postgres.NewRoutedReads(router); err != nil {
		return nil, err
	}
	if r.Projections, err = postgres.NewRoutedProjections(router); err != nil {
		return nil, err
	}
	if r.Owners, err = postgres.NewRoutedOwnerServices(router, directory); err != nil {
		return nil, err
	}
	if r.Uploads, err = postgres.NewRoutedUploads(router, directory); err != nil {
		return nil, err
	}
	if r.Economy, err = postgres.NewRoutedEconomy(router, directory); err != nil {
		return nil, err
	}
	if r.Actions, err = postgres.NewRoutedAttachmentActions(router, journal); err != nil {
		return nil, err
	}
	if r.Attachments, err = postgres.NewRoutedAttachments(router); err != nil {
		return nil, err
	}
	if r.Archives, err = postgres.NewRoutedArchives(router); err != nil {
		return nil, err
	}
	if r.Jobs, err = postgres.NewRoutedJobs(router); err != nil {
		return nil, err
	}
	if r.Trash, err = postgres.NewRoutedTrash(router, journal); err != nil {
		return nil, err
	}
	if r.ResourceOwners, err = postgres.NewResourceOwners(router); err != nil {
		return nil, err
	}
	return r, nil
}
