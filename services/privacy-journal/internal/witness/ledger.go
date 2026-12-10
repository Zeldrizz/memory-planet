package witness

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"math"
	"sync"
	"time"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/privacy"
)

type Ledger struct {
	config  Config
	objects *objects
}

func New(config Config) (*Ledger, error) {
	store, err := newObjects(config)
	if err != nil {
		return nil, err
	}
	return &Ledger{config: config, objects: store}, nil
}
func (l *Ledger) Close() { l.objects.Close() }

func validUUID(value string) bool {
	id, err := uuid.Parse(value)
	return err == nil && id != uuid.Nil && id.String() == value
}

func (l *Ledger) partition(id string) int {
	digest := sha256.Sum256([]byte(id))
	return int(digest[0]) & (l.config.Partitions - 1)
}
func envelopeKey(id string) string { return "events/" + id[:2] + "/" + id }

func (l *Ledger) readCatalogue(ctx context.Context) (catalogue, string, error) {
	var current catalogue
	raw, tag, err := l.objects.get(ctx, "control/catalogue", 64<<10)
	if err != nil {
		return current, "", err
	}
	if decodeCanonical(raw, &current) != nil || current.validate(l.config) != nil {
		return current, "", ErrCorrupt
	}
	return current, tag, nil
}
func (l *Ledger) readHead(ctx context.Context, partition int) (Head, string, error) {
	var current Head
	raw, tag, err := l.objects.get(ctx, headKey(partition), 64<<10)
	if err != nil {
		return current, "", err
	}
	if decodeCanonical(raw, &current) != nil || current.validate(l.config, partition) != nil {
		return current, "", ErrCorrupt
	}
	return current, tag, nil
}

// Initialize is an explicit operator operation, not a missing-object fallback.
// A catalogue is published only after every genesis head is durable. Existing
// active heads cannot be replaced by an empty ledger after loss of a catalogue.
func (l *Ledger) Initialize(ctx context.Context) error {
	if err := l.objects.verifyConditions(ctx); err != nil {
		return err
	}
	current, _, err := l.readCatalogue(ctx)
	if err == nil {
		if current.Epoch != l.config.Epoch || current.Site != l.config.Site || current.Phase != "OPEN" {
			return ErrFenced
		}
		heads, err := l.heads(ctx)
		if err != nil {
			return err
		}
		for _, head := range heads {
			if head.Epoch != current.Epoch || head.Site != current.Site || head.Phase != "OPEN" {
				return ErrFenced
			}
		}
		return nil
	}
	if !errors.Is(err, ErrMissing) {
		return err
	}
	for partition := 0; partition < l.config.Partitions; partition++ {
		head := Head{Version: 1, LedgerID: l.config.LedgerID, Partition: partition, Epoch: l.config.Epoch, Site: l.config.Site, Phase: "OPEN", Tail: zeroHash}
		raw, err := json.Marshal(head)
		if err != nil {
			return err
		}
		if err := l.objects.immutable(ctx, headKey(partition), raw); err != nil {
			return err
		}
	}
	current = catalogue{Version: 1, LedgerID: l.config.LedgerID, Partitions: l.config.Partitions, Epoch: l.config.Epoch, Site: l.config.Site, Phase: "OPEN"}
	raw, err := json.Marshal(current)
	if err != nil {
		return err
	}
	return l.objects.immutable(ctx, "control/catalogue", raw)
}

func (l *Ledger) Ready(ctx context.Context) error {
	current, _, err := l.readCatalogue(ctx)
	if err != nil {
		return err
	}
	if current.Phase != "OPEN" || current.Site != l.config.Site || current.Epoch != l.config.Epoch {
		return ErrFenced
	}
	return nil
}

// Append commits one receipt into the partition's immutable chain. Updating
// the head is the sole commit point and competes with CloseEpoch on that same
// object. Unlinked event/node objects never count as acknowledged history.
func (l *Ledger) Append(ctx context.Context, event wire.Envelope) (wire.Receipt, error) {
	ctx, cancel := context.WithTimeout(ctx, requestBudget)
	defer cancel()
	raw, err := event.Encode()
	if err != nil {
		return wire.Receipt{}, err
	}
	receipt := wire.Receipt{ID: event.ID, Reference: wire.HexHash(raw)}
	partition := l.partition(event.ID)
	var head Head
	var tag string
	var failures [3]error
	var control catalogue
	var group sync.WaitGroup
	group.Go(func() { failures[0] = l.objects.immutable(ctx, envelopeKey(event.ID), raw) })
	group.Go(func() { head, tag, failures[1] = l.readHead(ctx, partition) })
	group.Go(func() { control, _, failures[2] = l.readCatalogue(ctx) })
	group.Wait()
	for _, err := range failures {
		if err != nil {
			return wire.Receipt{}, err
		}
	}
	if control.Phase != "OPEN" ||
		control.Epoch != l.config.Epoch ||
		control.Site != l.config.Site ||
		head.Phase != "OPEN" ||
		head.Epoch != l.config.Epoch ||
		head.Site != l.config.Site {
		return wire.Receipt{}, ErrFenced
	}
	if head.LastID == receipt.ID && head.LastReference == receipt.Reference {
		return receipt, nil
	}
	if head.Sequence == math.MaxUint64 {
		return wire.Receipt{}, ErrCorrupt
	}
	entry := node{
		Version:   1,
		LedgerID:  l.config.LedgerID,
		Partition: partition,
		Epoch:     head.Epoch,
		Site:      head.Site,
		Sequence:  head.Sequence + 1,
		Previous:  head.Tail,
		ID:        receipt.ID,
		Reference: receipt.Reference,
	}
	encoded, err := json.Marshal(entry)
	if err != nil {
		return wire.Receipt{}, err
	}
	hash := wire.HexHash(encoded)
	if err := l.objects.immutable(ctx, "nodes/"+hash[:2]+"/"+hash, encoded); err != nil {
		return wire.Receipt{}, err
	}
	head.Sequence = entry.Sequence
	head.Tail = hash
	head.LastID = receipt.ID
	head.LastReference = receipt.Reference
	encoded, err = json.Marshal(head)
	if err != nil {
		return wire.Receipt{}, err
	}
	if _, err := l.objects.put(ctx, headKey(partition), encoded, tag, false); err != nil {
		return wire.Receipt{}, err
	}
	if err := ctx.Err(); err != nil {
		return wire.Receipt{}, err
	}
	return receipt, nil
}

func (l *Ledger) Read(ctx context.Context, receipt wire.Receipt) ([]byte, error) {
	if !validUUID(receipt.ID) || !validHash(receipt.Reference) {
		return nil, ErrCorrupt
	}
	raw, _, err := l.objects.get(ctx, envelopeKey(receipt.ID), 2<<20)
	if err != nil {
		return nil, err
	}
	var event wire.Envelope
	if wire.HexHash(raw) != receipt.Reference || decodeCanonical(raw, &event) != nil || event.Validate() != nil || event.ID != receipt.ID {
		return nil, ErrCorrupt
	}
	return raw, nil
}

// readCurrentHead establishes a conditional read barrier. Even if a provider
// returns a stale GET, its old ETag cannot pass the current object's CAS. The
// unchanged body preserves the sequence, phase and chain; it adds no receipt.
func (l *Ledger) readCurrentHead(ctx context.Context, partition int) (Head, error) {
	for {
		if err := ctx.Err(); err != nil {
			return Head{}, err
		}
		raw, tag, err := l.objects.bulkGet(ctx, headKey(partition), 64<<10)
		if err != nil {
			return Head{}, err
		}
		var head Head
		if decodeCanonical(raw, &head) != nil || head.validate(l.config, partition) != nil {
			return Head{}, ErrCorrupt
		}
		_, err = l.objects.writeObject(ctx, l.objects.recovery, headKey(partition), raw, tag, false, "application/json")
		if errors.Is(err, ErrPrecondition) {
			wait := time.NewTimer(10 * time.Millisecond)
			select {
			case <-ctx.Done():
				wait.Stop()
				return Head{}, ctx.Err()
			case <-wait.C:
			}
			continue
		}
		if err != nil {
			return Head{}, err
		}
		return head, nil
	}
}

// heads reads a fixed vector; each partition's chain below that tip is immutable.
func (l *Ledger) heads(ctx context.Context) ([]Head, error) {
	heads := make([]Head, l.config.Partitions)
	failures := make([]error, len(heads))
	semaphore := make(chan struct{}, recoveryParallelism)
	var group sync.WaitGroup
	for partition := range heads {
		group.Go(func() {
			select {
			case semaphore <- struct{}{}:
			case <-ctx.Done():
				failures[partition] = ctx.Err()
				return
			}
			defer func() { <-semaphore }()
			heads[partition], failures[partition] = l.readCurrentHead(ctx, partition)
		})
	}
	group.Wait()
	for _, err := range failures {
		if err != nil {
			return nil, err
		}
	}
	return heads, nil
}

func hashVector(heads []Head) string {
	raw, _ := json.Marshal(heads)
	return wire.HexHash(raw)
}
