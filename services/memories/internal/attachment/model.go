// Package attachment holds logical attachment policy, independent of SQL/media.
package attachment

import (
	"encoding/hex"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/attachments"
	"memoryplanet/platform/fault"
)

func ValidID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id != uuid.Nil && id.String() == value
}
func ValidateReservation(in wire.Reservation) error {
	for _, id := range []string{in.AssetID, in.UploadID, in.MemoryID, in.OwnerID, in.RecoveryEpoch} {
		if !ValidID(id) {
			return fault.New("invalid_request")
		}
	}
	if len(in.RequestHash) != 32 || !utf8.ValidString(in.DisplayName) ||
		utf8.RuneCountInString(in.DisplayName) > 255 {
		return fault.New("invalid_request")
	}
	switch in.Kind {
	case "IMAGE", "VIDEO", "AUDIO", "ATTACHMENT":
		return nil
	}
	return fault.New("invalid_request")
}
func ValidateFence(f wire.Fence) error {
	for _, id := range []string{f.AssetID, f.UploadID, f.MemoryID, f.OwnerID, f.RecoveryEpoch} {
		if !ValidID(id) {
			return fault.New("invalid_request")
		}
	}
	if f.AssetGeneration < 1 || f.MemoryGeneration < 1 || f.OwnerGeneration < 1 {
		return fault.New("invalid_request")
	}
	return nil
}
func ValidateResult(in wire.Result) error {
	if err := ValidateFence(in.Fence); err != nil {
		return err
	}
	if in.Revision < 1 || len(in.FailureCode) > 100 || len(in.Descriptor.Variants) > 32 {
		return fault.New("invalid_request")
	}
	switch in.State {
	case "VERIFYING", "PROCESSING", "READY", "FAILED":
	default:
		return fault.New("invalid_request")
	}
	d := in.Descriptor
	if d.SourceQuality != "ORIGINAL" && d.SourceQuality != "OPTIMIZED" {
		return fault.New("invalid_request")
	}
	if in.State == "READY" && (!ValidID(d.ManifestID) || len(d.Variants) == 0) {
		return fault.New("invalid_request")
	}
	ids := map[string]bool{}
	roles := map[string]bool{}
	for _, variant := range d.Variants {
		hash, err := hex.DecodeString(variant.SHA256)
		if err != nil || len(hash) != 32 || strings.ToLower(variant.SHA256) != variant.SHA256 ||
			!ValidID(variant.ID) ||
			!ValidID(variant.BlobID) ||
			ids[variant.ID] ||
			roles[variant.Role] ||
			variant.Bytes < 1 ||
			len(variant.MIME) > 100 ||
			!strings.Contains(variant.MIME, "/") ||
			strings.ContainsAny(variant.MIME, "\r\n") {
			return fault.New("invalid_request")
		}
		switch variant.Role {
		case "THUMBNAIL", "DISPLAY", "PLAYBACK", "POSTER", "DOWNLOAD":
		default:
			return fault.New("invalid_request")
		}
		ids[variant.ID] = true
		roles[variant.Role] = true
	}
	return nil
}
func AcceptTransition(current, next string) bool {
	switch current {
	case "AWAITING_UPLOAD":
		return next == "VERIFYING" || next == "PROCESSING" || next == "READY" || next == "FAILED"
	case "VERIFYING":
		return next == "VERIFYING" || next == "PROCESSING" || next == "READY" || next == "FAILED"
	case "PROCESSING":
		return next == "PROCESSING" || next == "READY" || next == "FAILED"
	case "READY":
		return next == "READY"
	case "FAILED":
		return next == "FAILED"
	}
	return false
}
