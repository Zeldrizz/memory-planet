package recovery

// RuntimeResult attests only the owning service's offline reconciliation. A
// coordinator still needs peer agreement, broker and boundary verification.
type RuntimeResult struct {
	Stamp             Stamp  `json:"stamp"`
	Owner             string `json:"owner"`
	Reconciled        bool   `json:"reconciled"`
	ApplicationOpened bool   `json:"application_opened"`
}
