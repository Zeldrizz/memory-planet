package witness

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

const zeroHash = "0000000000000000000000000000000000000000000000000000000000000000"

type catalogue struct {
	Version      int    `json:"version"`
	LedgerID     string `json:"ledger_id"`
	Partitions   int    `json:"partitions"`
	Epoch        uint64 `json:"epoch"`
	Site         string `json:"site"`
	Phase        string `json:"phase"`
	ClosedDigest string `json:"closed_digest,omitempty"`
	NextSite     string `json:"next_site,omitempty"`
	Checkpoint   string `json:"checkpoint,omitempty"`
}

type Head struct {
	Version       int    `json:"version"`
	LedgerID      string `json:"ledger_id"`
	Partition     int    `json:"partition"`
	Epoch         uint64 `json:"epoch"`
	Site          string `json:"site"`
	Phase         string `json:"phase"`
	Sequence      uint64 `json:"sequence"`
	Tail          string `json:"tail"`
	LastID        string `json:"last_id,omitempty"`
	LastReference string `json:"last_reference,omitempty"`
}

type node struct {
	Version   int    `json:"version"`
	LedgerID  string `json:"ledger_id"`
	Partition int    `json:"partition"`
	Epoch     uint64 `json:"epoch"`
	Site      string `json:"site"`
	Sequence  uint64 `json:"sequence"`
	Previous  string `json:"previous"`
	ID        string `json:"id"`
	Reference string `json:"reference"`
}

func validHash(value string) bool {
	return len(value) == 64 && strings.Trim(value, "0123456789abcdef") == ""
}
func headKey(partition int) string { return fmt.Sprintf("control/heads/%03x", partition) }

func decodeCanonical(raw []byte, value any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(value) != nil || decoder.Decode(new(any)) != io.EOF {
		return ErrCorrupt
	}
	canonical, err := json.Marshal(value)
	if err != nil || !bytes.Equal(canonical, raw) {
		return ErrCorrupt
	}
	return nil
}

func (c catalogue) validate(config Config) error {
	if c.Version != 1 || c.LedgerID != config.LedgerID || c.Partitions != config.Partitions || c.Epoch == 0 || !siteName.MatchString(c.Site) {
		return ErrCorrupt
	}
	if c.Checkpoint != "" && !validHash(c.Checkpoint) {
		return ErrCorrupt
	}
	switch c.Phase {
	case "OPEN", "SEALING":
		if c.ClosedDigest != "" || c.NextSite != "" {
			return ErrCorrupt
		}
	case "CLOSED":
		if !validHash(c.ClosedDigest) || c.NextSite != "" {
			return ErrCorrupt
		}
	case "OPENING":
		if !validHash(c.ClosedDigest) || !siteName.MatchString(c.NextSite) {
			return ErrCorrupt
		}
	default:
		return ErrCorrupt
	}
	return nil
}

func (h Head) validate(config Config, partition int) error {
	if h.Version != 1 || h.LedgerID != config.LedgerID || h.Partition != partition || h.Epoch == 0 || !siteName.MatchString(h.Site) || !validHash(h.Tail) {
		return ErrCorrupt
	}
	if h.Phase != "OPEN" && h.Phase != "CLOSED" {
		return ErrCorrupt
	}
	if h.Sequence == 0 {
		if h.Tail != zeroHash || h.LastID != "" || h.LastReference != "" {
			return ErrCorrupt
		}
	} else if h.Tail == zeroHash || !validHash(h.LastReference) || !validUUID(h.LastID) {
		return ErrCorrupt
	}
	return nil
}
