package recovery

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash"
	"math"
	"strings"

	"memoryplanet/contracts/discovery"
)

const ProjectionPageSize = 512

type ProjectionCursor struct {
	OwnerID  string `json:"owner_id"`
	MemoryID string `json:"memory_id"`
}

func (c ProjectionCursor) Valid() bool {
	return (c.OwnerID == "" && c.MemoryID == "") ||
		(discovery.ValidID(c.OwnerID) && (c.MemoryID == "" || discovery.ValidID(c.MemoryID)))
}
func (c ProjectionCursor) Key() string { return c.OwnerID + "/" + c.MemoryID }

type ProjectionOwner struct {
	ID         string `json:"id"`
	Generation int64  `json:"generation"`
	Revision   int64  `json:"revision"`
	Tombstoned bool   `json:"tombstoned"`
	Active     bool   `json:"active"`
}
type ProjectionEntry struct {
	Owner ProjectionOwner  `json:"owner"`
	Point *discovery.Point `json:"point,omitempty"`
}

func (e ProjectionEntry) Cursor() ProjectionCursor {
	c := ProjectionCursor{OwnerID: e.Owner.ID}
	if e.Point != nil {
		c.MemoryID = e.Point.ID
	}
	return c
}
func (e ProjectionEntry) Valid() bool {
	o := e.Owner
	if !discovery.ValidID(o.ID) || o.Generation < 1 || o.Revision < 1 || (o.Tombstoned && o.Active) {
		return false
	}
	if e.Point == nil {
		return true
	}
	p := e.Point
	return o.Active && !o.Tombstoned && discovery.ValidID(p.ID) &&
		!math.IsNaN(p.Longitude) && !math.IsInf(p.Longitude, 0) &&
		!math.IsNaN(p.Latitude) && !math.IsInf(p.Latitude, 0) &&
		p.Longitude >= -180 && p.Longitude <= 180 && p.Latitude >= -90 && p.Latitude <= 90
}

type ProjectionPage struct {
	Stamp    Stamp             `json:"stamp"`
	After    ProjectionCursor  `json:"after"`
	Entries  []ProjectionEntry `json:"entries"`
	Next     ProjectionCursor  `json:"next"`
	Complete bool              `json:"complete"`
}

func (p ProjectionPage) Valid() bool {
	if !p.Stamp.Valid() || !p.After.Valid() || !p.Next.Valid() || len(p.Entries) > ProjectionPageSize ||
		(!p.Complete && len(p.Entries) != ProjectionPageSize) {
		return false
	}
	last := p.After
	for _, e := range p.Entries {
		if !e.Valid() || e.Cursor().Key() <= last.Key() {
			return false
		}
		last = e.Cursor()
	}
	return p.Next == last
}
func (p ProjectionPage) Digest() string {
	raw, _ := json.Marshal(p)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

type ProjectionProof struct {
	Stamp  Stamp  `json:"stamp"`
	Owners int64  `json:"owners"`
	Points int64  `json:"points"`
	SHA256 string `json:"sha256"`
}

func (p ProjectionProof) Valid() bool {
	return p.Stamp.Valid() && p.Owners >= 0 && p.Points >= 0 && len(p.SHA256) == 64 &&
		strings.Trim(p.SHA256, "0123456789abcdef") == ""
}

type ProjectionBuilder struct {
	stamp          Stamp
	hash           hash.Hash
	owner          ProjectionOwner
	previous       ProjectionCursor
	owners, points int64
}

func NewProjectionBuilder(stamp Stamp) (*ProjectionBuilder, error) {
	if !stamp.Valid() {
		return nil, errors.New("invalid projection stamp")
	}
	h := sha256.New()
	h.Write([]byte("memoryplanet.restore.projection.v1\n"))
	raw, _ := json.Marshal(stamp)
	h.Write(raw)
	h.Write([]byte("\n"))
	return &ProjectionBuilder{stamp: stamp, hash: h}, nil
}
func (b *ProjectionBuilder) Add(e ProjectionEntry) error {
	if !e.Valid() || e.Cursor().Key() <= b.previous.Key() {
		return errors.New("invalid projection order")
	}
	if e.Point == nil {
		if b.owner.ID == e.Owner.ID {
			return errors.New("duplicate projection owner")
		}
		b.owner = e.Owner
		b.owners++
	} else {
		if b.owner != e.Owner {
			return errors.New("projection point missing owner")
		}
		b.points++
	}
	raw, _ := json.Marshal(e)
	b.hash.Write(raw)
	b.hash.Write([]byte("\n"))
	b.previous = e.Cursor()
	return nil
}
func (b *ProjectionBuilder) Seal() ProjectionProof {
	return ProjectionProof{
		Stamp:  b.stamp,
		Owners: b.owners,
		Points: b.points,
		SHA256: hex.EncodeToString(b.hash.Sum(nil)),
	}
}

type ProjectionCommand struct {
	Action string           `json:"action"`
	After  ProjectionCursor `json:"after"`
	Page   *ProjectionPage  `json:"page,omitempty"`
	Proof  *ProjectionProof `json:"proof,omitempty"`
}
type ProjectionReply struct {
	Stamp             Stamp            `json:"stamp"`
	Next              ProjectionCursor `json:"next"`
	Complete          bool             `json:"complete"`
	Page              *ProjectionPage  `json:"page,omitempty"`
	Proof             *ProjectionProof `json:"proof,omitempty"`
	Acknowledged      bool             `json:"acknowledged"`
	ApplicationOpened bool             `json:"application_opened"`
}
