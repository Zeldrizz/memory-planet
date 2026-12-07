package uploads

import (
	"memoryplanet/contracts/archives"
	"memoryplanet/contracts/attachments"
)

// Access is a current Memories decision for one upload. Physical state, expiry,
// part hashes and quota remain Media's responsibility. It is never cached.
type Access struct {
	Archive *archives.Workflow `json:"archive,omitempty"`
	Fence   attachments.Fence  `json:"fence"`
	Mutable bool               `json:"mutable"`
}
