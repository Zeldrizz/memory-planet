package postgres

import (
	"memoryplanet/archives/internal/deletion"
	"memoryplanet/archives/internal/exporter"
	"memoryplanet/archives/internal/importer"
	"memoryplanet/archives/internal/transport"
	"memoryplanet/archives/internal/workflow"
)

var (
	_ workflow.Repository             = (*RoutedRepository)(nil)
	_ exporter.Repository             = (*RoutedRepository)(nil)
	_ importer.Repository             = (*RoutedRepository)(nil)
	_ importer.ApplicationRepository  = (*RoutedRepository)(nil)
	_ importer.CancellationRepository = (*RoutedRepository)(nil)
	_ importer.RenewalRepository      = (*RoutedRepository)(nil)
	_ transport.Queries               = (*RoutedRepository)(nil)
	_ transport.ImportQueries         = (*RoutedRepository)(nil)
	_ transport.Proofs                = (*RoutedRepository)(nil)
	_ deletion.Repository             = (*RoutedRepository)(nil)
	_ transport.AuditQueries          = (*RoutedRepository)(nil)
)
