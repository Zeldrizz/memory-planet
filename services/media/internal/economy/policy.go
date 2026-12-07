package economy

import wire "memoryplanet/contracts/economy"

// Evaluate requires all current renditions to be verified and smaller together
// than the original. A thumbnail alone is not an archival-quality replacement.
func Evaluate(preview wire.Preview, suitable bool) wire.Preview {
	preview.Eligible = suitable && preview.State != "APPLIED" && preview.State != "PENDING"
	preview.Reason = "copy_not_suitable"
	if preview.Eligible || preview.State == "PENDING" || preview.State == "APPLIED" {
		preview.Reason = ""
		preview.ReclaimableBytes = preview.OriginalBytes
	}
	return preview
}
