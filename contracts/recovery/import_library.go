package recovery

import (
	"encoding/json"

	"memoryplanet/contracts/archives"
	"memoryplanet/contracts/discovery"
	"memoryplanet/contracts/privacy"
)

type ImportLibraryInspection struct {
	Stamp         Stamp                         `json:"stamp"`
	Request       archives.ImportLibraryRequest `json:"request"`
	Offset        int                           `json:"offset"`
	Total         int                           `json:"total"`
	LibrarySHA256 string                        `json:"library_sha256"`
}

func (i ImportLibraryInspection) Digest() string {
	raw, _ := json.Marshal(i)
	return privacy.HexHash(raw)
}
func (i ImportLibraryInspection) Valid() bool {
	w := i.Request.Workflow
	return i.Stamp.Valid() && discovery.ValidID(w.ID) && discovery.ValidID(w.OwnerID) &&
		discovery.ValidID(w.RecoveryEpoch) &&
		w.Kind == "IMPORT" &&
		w.Generation > 0 &&
		w.OwnerGeneration > 0 &&
		i.Offset >= 0 &&
		i.Offset%100 == 0 &&
		i.Total >= 0 &&
		i.Total <= 30000 &&
		i.Offset <= i.Total &&
		len(i.Request.Nodes) == min(100, i.Total-i.Offset) &&
		(i.Total == 0 || len(i.Request.Nodes) > 0) &&
		validImportHash(i.LibrarySHA256)
}
func validImportHash(value string) bool {
	if len(value) != 64 {
		return false
	}
	for _, v := range value {
		if !(v >= '0' && v <= '9' || v >= 'a' && v <= 'f') {
			return false
		}
	}
	return true
}

type ImportLibraryNodeCheckpoint struct {
	AdmissionSHA256 string `json:"admission_sha256"`
	Kind            string `json:"kind"`
	Key             string `json:"key"`
	ID              string `json:"id,omitempty"`
	Outcome         string `json:"outcome"`
}
type ImportLibraryCheckpoint struct {
	Stamp         Stamp                         `json:"stamp"`
	Workflow      archives.Workflow             `json:"workflow"`
	Offset        int                           `json:"offset"`
	Total         int                           `json:"total"`
	LibrarySHA256 string                        `json:"library_sha256"`
	RequestSHA256 string                        `json:"request_sha256"`
	Nodes         []ImportLibraryNodeCheckpoint `json:"nodes"`
}
type ImportLibraryPage struct {
	Stamp      Stamp                    `json:"stamp"`
	Inspection *ImportLibraryInspection `json:"inspection,omitempty"`
}
