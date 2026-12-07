package recovery

import (
	"strings"
	"time"

	"memoryplanet/contracts/discovery"
)

// WriteCut irreversibly closes new copy admissions after every selected object
// has a verified replacement. Closing SQL alone does not stop an in-flight PUT.
type WriteCut struct {
	Stamp    Stamp         `json:"stamp"`
	Storage  StorageTarget `json:"storage"`
	ID       string        `json:"id"`
	ClosedAt time.Time     `json:"closed_at"`
}

func (c WriteCut) Valid() bool {
	return c.Stamp.Valid() && c.Storage.Valid() && c.Storage.RestoreID == c.Stamp.RestoreID &&
		discovery.ValidID(c.ID) &&
		!c.ClosedAt.IsZero()
}

// WriteQuiescence is emitted by the storage-specific operator fence after
// revoking all pre-cut write credentials and stopping the destination backend.
// A timeout, failed GET or absence in a bucket listing is never this proof.
type WriteQuiescence struct {
	Cut                  WriteCut  `json:"cut"`
	BackendID            string    `json:"backend_id"`
	RevokedWritersSHA256 string    `json:"revoked_writers_sha256"`
	StoppedAt            time.Time `json:"stopped_at"`
	RestartedAt          time.Time `json:"restarted_at"`
}

func (q WriteQuiescence) Valid() bool {
	hash := func(s string) bool { return len(s) == 64 && strings.Trim(s, "0123456789abcdef") == "" }
	return q.Cut.Valid() && hash(q.BackendID) && hash(q.RevokedWritersSHA256) &&
		!q.StoppedAt.Before(q.Cut.ClosedAt) &&
		q.RestartedAt.After(q.StoppedAt)
}
