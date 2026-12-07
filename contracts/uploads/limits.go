package uploads

// Multipart limits describe the storage protocol, not a user file-size policy.
// Per-account storage reservations decide whether an upload fits the available
// space. Keep these values shared by admission and part planning.
const (
	PartSize int64 = 8 << 20
	MaxParts       = 10_000
	MaxBytes       = PartSize * MaxParts
)
