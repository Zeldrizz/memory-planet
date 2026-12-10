package scenario

// Fixture is the explicit prepared dataset. Normal run never repairs it.
type Fixture struct {
	Baseline  Baseline        `json:"baseline"`
	Mutations MutationFixture `json:"mutations"`
}

func (f Fixture) Validate() error {
	if f.Baseline.Validate() != nil {
		return ErrFixture
	}
	return f.Mutations.Validate(f.Baseline)
}

func (f MutationFixture) Validate(b Baseline) error {
	if b.Validate() != nil || f.Version != 1 || f.Namespace != b.Namespace || f.OwnerID != b.OwnerID || f.ReaderID == f.OwnerID ||
		f.TagID == b.TagID || f.PrivateCategoryID == f.AccessCategoryID || !b.Bounds.contains(f.AccessRecord.Point) ||
		f.AccessRecord.Title != "Access probe "+f.Namespace || f.AccessRecord.Body == "" {
		return ErrFixture
	}
	seen := map[string]bool{}
	for _, id := range []string{f.OwnerID, f.ReaderID, f.TagID, f.PrivateCategoryID, f.AccessCategoryID, f.GroupID, f.AccessRecord.ID} {
		if !validID(id) || seen[id] {
			return ErrFixture
		}
		seen[id] = true
	}
	for _, record := range b.Records {
		if record.ID == f.AccessRecord.ID {
			return ErrFixture
		}
	}
	return nil
}
