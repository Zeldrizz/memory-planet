// Package storage defines physical usage and bounded lifecycle read contracts.
package storage

const TrashPageSize = 512

type Usage struct {
	LimitBytes            int64 `json:"limit_bytes"`
	CommittedBytes        int64 `json:"committed_bytes"`
	ReservedBytes         int64 `json:"reserved_bytes"`
	TrashBytes            int64 `json:"trash_bytes"`
	OriginalBytes         int64 `json:"original_bytes"`
	DerivativeBytes       int64 `json:"derivative_bytes"`
	PendingCleanupBytes   int64 `json:"pending_cleanup_bytes"`
	TemporaryArchiveBytes int64 `json:"temporary_archive_bytes"`
}

// Snapshot revision covers physical counters AND their classifications. It is
// separate from the public quota If-Match version.
type Snapshot struct {
	Usage    Usage
	Revision int64
}
type TrashQuery struct {
	Revision      int64  `json:"revision"`
	After         string `json:"after"`
	RecoveryEpoch string `json:"recovery_epoch"`
}
type TrashPage struct {
	OwnerID         string   `json:"owner_id"`
	OwnerGeneration int64    `json:"owner_generation"`
	RecoveryEpoch   string   `json:"recovery_epoch"`
	Revision        int64    `json:"revision"`
	IDs             []string `json:"ids"`
	Next            string   `json:"next"`
}
