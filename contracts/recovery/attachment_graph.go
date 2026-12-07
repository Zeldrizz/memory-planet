package recovery

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash"
	"strings"
)

// AttachmentGraph binds the complete ordered receipt set, including cancelled
// preparations with no physical asset. Equality is a cross-owner gate only;
// it does not open the application or replace object/privacy verification.
type AttachmentGraph struct {
	Stamp  Stamp  `json:"stamp"`
	Count  int64  `json:"count"`
	SHA256 string `json:"sha256"`
}

func (g AttachmentGraph) Valid() bool {
	return g.Stamp.Valid() && g.Count >= 0 && len(g.SHA256) == 64 &&
		strings.Trim(g.SHA256, "0123456789abcdef") == ""
}

type AttachmentGraphBuilder struct {
	stamp    Stamp
	digest   hash.Hash
	previous string
	count    int64
}

func NewAttachmentGraph(stamp Stamp) (*AttachmentGraphBuilder, error) {
	if !stamp.Valid() {
		return nil, errors.New("invalid graph stamp")
	}
	h := sha256.New()
	h.Write([]byte("memoryplanet.restore.attachments.v1\n"))
	raw, _ := json.Marshal(stamp)
	h.Write(raw)
	h.Write([]byte("\n"))
	return &AttachmentGraphBuilder{stamp: stamp, digest: h}, nil
}
func (b *AttachmentGraphBuilder) Add(id, requestHash string, r AttachmentResolution) error {
	f := r.Result.Fence
	logical := LogicalAttachment{Stamp: r.Stamp, Fence: f, Version: 1, PhysicalRevision: r.Result.Revision,
		Kind: "ATTACHMENT", State: r.Result.State, MemoryState: "DRAFT"}
	if !logical.Valid() || r.Stamp != b.stamp || f.AssetID != id || id <= b.previous ||
		r.Result.Revision < 1 || r.RequestDigest != requestHash || len(requestHash) != 64 ||
		strings.Trim(requestHash, "0123456789abcdef") != "" {
		return errors.New("invalid graph receipt binding")
	}
	switch r.Result.State {
	case "READY", "FAILED":
		if r.Terminal {
			return errors.New("terminal graph receipt available")
		}
	case "CANCELLED", "PURGING", "PURGED":
		if !r.Terminal || r.Result.Descriptor.OriginalAvailable || r.Result.Descriptor.ManifestID != "" ||
			len(r.Result.Descriptor.Variants) != 0 {
			return errors.New("terminal graph receipt exposes content")
		}
	default:
		return errors.New("unfinished graph receipt")
	}
	switch r.Continuation {
	case "": // Older receipts cannot authorize import continuation.
	case "RETAINED":
		if r.Terminal {
			return errors.New("retained continuation is terminal")
		}
	case "INTERRUPTED", "REMOVED":
		if !r.Terminal {
			return errors.New("closed continuation is still live")
		}
	default:
		return errors.New("unknown attachment continuation")
	}
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}
	b.digest.Write(raw)
	b.digest.Write([]byte("\n"))
	b.previous = id
	b.count++
	return nil
}
func (b *AttachmentGraphBuilder) Seal() AttachmentGraph {
	return AttachmentGraph{Stamp: b.stamp, Count: b.count, SHA256: hex.EncodeToString(b.digest.Sum(nil))}
}
