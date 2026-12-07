package memory

type Facet struct {
	Kind    string `json:"-"`
	ID      string `json:"id"`
	Name    string `json:"name"`
	OwnerID string `json:"owner_id,omitempty"`
}

func (f Facet) Key() string { return f.Kind + ":" + f.ID }
