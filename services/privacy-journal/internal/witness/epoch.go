package witness

import (
	"context"
	"encoding/json"
	"errors"
	"math"
)

type Cut struct {
	LedgerID string `json:"ledger_id"`
	Epoch    uint64 `json:"epoch"`
	Site     string `json:"site"`
	Digest   string `json:"digest"`
	Heads    []Head `json:"heads"`
}

// CloseEpoch seals every head with compare-and-swap. An in-flight old append
// either commits before that partition's seal and is included in the cut, or
// loses its conditional head update. Partial closure is resumable and is never
// reported as a complete cut.
func (l *Ledger) CloseEpoch(ctx context.Context) (Cut, error) {
	var cut Cut
	current, tag, err := l.readCatalogue(ctx)
	if err != nil {
		return cut, err
	}
	if current.Epoch != l.config.Epoch || current.Site != l.config.Site {
		return cut, ErrFenced
	}
	if current.Phase == "CLOSED" {
		return l.ClosedCut(ctx)
	}
	if current.Phase == "OPEN" {
		current.Phase = "SEALING"
		raw, _ := json.Marshal(current)
		if _, err := l.objects.put(ctx, "control/catalogue", raw, tag, false); err != nil {
			return cut, err
		}
	} else if current.Phase != "SEALING" && current.Phase != "CLOSED" {
		return cut, ErrFenced
	}
	heads := make([]Head, l.config.Partitions)
	for partition := range heads {
		for {
			if err := ctx.Err(); err != nil {
				return cut, err
			}
			head, tag, err := l.readHead(ctx, partition)
			if err != nil {
				return cut, err
			}
			if head.Epoch != l.config.Epoch || head.Site != l.config.Site {
				return cut, ErrFenced
			}
			if head.Phase == "CLOSED" {
				heads[partition] = head
				break
			}
			head.Phase = "CLOSED"
			raw, _ := json.Marshal(head)
			_, err = l.objects.put(ctx, headKey(partition), raw, tag, false)
			if errors.Is(err, ErrPrecondition) {
				continue
			}
			if err != nil {
				return cut, err
			}
			heads[partition] = head
			break
		}
	}
	cut = Cut{LedgerID: l.config.LedgerID, Epoch: l.config.Epoch, Site: l.config.Site, Digest: hashVector(heads), Heads: heads}
	raw, err := json.Marshal(cut)
	if err != nil {
		return Cut{}, err
	}
	if err := l.objects.immutable(ctx, "cuts/"+cut.Digest, raw); err != nil {
		return Cut{}, err
	}
	current, tag, err = l.readCatalogue(ctx)
	if err != nil {
		return Cut{}, err
	}
	if current.Epoch != cut.Epoch || current.Site != cut.Site || (current.Phase != "SEALING" && current.Phase != "CLOSED") {
		return Cut{}, ErrFenced
	}
	if current.Phase == "CLOSED" && current.ClosedDigest != cut.Digest {
		return Cut{}, ErrCorrupt
	}
	current.Phase = "CLOSED"
	current.ClosedDigest = cut.Digest
	raw, _ = json.Marshal(current)
	if _, err := l.objects.put(ctx, "control/catalogue", raw, tag, false); err != nil {
		return Cut{}, err
	}
	return cut, nil
}

// OpenEpoch moves to the next epoch only after the prior vector was completely
// closed. It never resets a sequence or removes the previous chain prefix.
func (l *Ledger) OpenEpoch(ctx context.Context, nextSite string) error {
	if !siteName.MatchString(nextSite) {
		return ErrCorrupt
	}
	current, tag, err := l.readCatalogue(ctx)
	if err != nil {
		return err
	}
	if l.config.Epoch < math.MaxUint64 && current.Epoch == l.config.Epoch+1 && current.Site == nextSite && current.Phase == "OPEN" {
		return nil
	}
	if current.Epoch != l.config.Epoch || current.Site != l.config.Site || current.Epoch == math.MaxUint64 {
		return ErrFenced
	}
	if current.Phase == "CLOSED" {
		closed, err := l.ClosedCut(ctx)
		if err != nil || closed.Digest != current.ClosedDigest {
			return ErrCorrupt
		}
		current.Phase = "OPENING"
		current.NextSite = nextSite
		raw, _ := json.Marshal(current)
		if _, err := l.objects.put(ctx, "control/catalogue", raw, tag, false); err != nil {
			return err
		}
	} else if current.Phase != "OPENING" || current.NextSite != nextSite {
		return ErrFenced
	}
	for partition := 0; partition < l.config.Partitions; partition++ {
		head, tag, err := l.readHead(ctx, partition)
		if err != nil {
			return err
		}
		if head.Epoch == current.Epoch+1 && head.Site == nextSite && head.Phase == "OPEN" {
			continue
		}
		if head.Epoch != current.Epoch || head.Site != current.Site || head.Phase != "CLOSED" {
			return ErrFenced
		}
		head.Epoch++
		head.Site = nextSite
		head.Phase = "OPEN"
		raw, _ := json.Marshal(head)
		if _, err := l.objects.put(ctx, headKey(partition), raw, tag, false); err != nil {
			return err
		}
	}
	current, tag, err = l.readCatalogue(ctx)
	if err != nil {
		return err
	}
	if current.Epoch != l.config.Epoch || current.Site != l.config.Site || current.Phase != "OPENING" || current.NextSite != nextSite {
		return ErrFenced
	}
	current.Epoch++
	current.Site = nextSite
	current.Phase = "OPEN"
	current.NextSite = ""
	current.ClosedDigest = ""
	raw, _ := json.Marshal(current)
	_, err = l.objects.put(ctx, "control/catalogue", raw, tag, false)
	return err
}

// ClosedCut is read from the independently committed catalogue pointer, not a
// caller-selected historical object or the contents of either journal volume.
func (l *Ledger) ClosedCut(ctx context.Context) (Cut, error) {
	var cut Cut
	current, _, err := l.readCatalogue(ctx)
	if err != nil {
		return cut, err
	}
	if current.Phase != "CLOSED" {
		return cut, ErrFenced
	}
	raw, _, err := l.objects.get(ctx, "cuts/"+current.ClosedDigest, 256<<10)
	if err != nil {
		return cut, err
	}
	if decodeCanonical(raw, &cut) != nil ||
		cut.LedgerID != l.config.LedgerID ||
		cut.Epoch != current.Epoch ||
		cut.Site != current.Site ||
		len(cut.Heads) != l.config.Partitions ||
		cut.Digest != current.ClosedDigest ||
		hashVector(cut.Heads) != cut.Digest {
		return Cut{}, ErrCorrupt
	}
	for partition, head := range cut.Heads {
		if head.validate(l.config, partition) != nil || head.Phase != "CLOSED" || head.Epoch != current.Epoch || head.Site != current.Site {
			return Cut{}, ErrCorrupt
		}
		actual, err := l.readCurrentHead(ctx, partition)
		if err != nil || actual != head {
			return Cut{}, ErrCorrupt
		}
	}
	return cut, nil
}
