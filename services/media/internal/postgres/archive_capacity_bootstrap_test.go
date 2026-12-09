package postgres

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/archives"
)

func TestArchiveCapacityBackfillKeepsBindingAndConservativeBytes(t *testing.T) {
	for _, scenario := range []string{"active-legacy", "retained", "closed-with-receipt", "receipt-without-owner-row", "negative-fence", "bad-hash", "wrong-owner", "changed-bytes", "resurrected-generation", "released-active", "negative-plus-workflow"} {
		t.Run(scenario, func(t *testing.T) {
			w := wire.Workflow{ID: uuid.NewString(), OwnerID: uuid.NewString(), Kind: "EXPORT", Generation: 1, OwnerGeneration: 1, RecoveryEpoch: uuid.NewString()}
			source := archiveCapacityWorkflow{Workflow: w, Requested: 128, Reserved: 128, State: "ACTIVE"}
			admission := archiveCapacityReceipt{Workflow: w, Bytes: 128}
			q := wire.ReservationRequest{Workflow: w, Bytes: 128}
			hash := archiveGrantHash(q)
			var workflow, receipt, fence, digest []byte
			encode := func(v any) []byte {
				raw, err := json.Marshal(v)
				if err != nil {
					t.Fatal(err)
				}
				return raw
			}
			workflow = encode(source)
			switch scenario {
			case "retained":
				source.State = "RETAINED"
				workflow = encode(source)
			case "closed-with-receipt":
				source.Generation++
				source.State = "CLOSED"
				source.Reserved = 0
				source.Released = true
				workflow = encode(source)
				receipt = encode(admission)
				digest = hash[:]
			case "receipt-without-owner-row":
				workflow = nil
				receipt = encode(admission)
				digest = hash[:]
			case "negative-fence":
				workflow = nil
				w.Generation++
				fence = encode(w)
			case "bad-hash":
				receipt = encode(admission)
				digest = make([]byte, 32)
			case "wrong-owner":
				source.OwnerID = uuid.NewString()
				workflow = encode(source)
				receipt = encode(admission)
				digest = hash[:]
			case "changed-bytes":
				source.Requested++
				workflow = encode(source)
				receipt = encode(admission)
				digest = hash[:]
			case "resurrected-generation":
				source.Generation++
				workflow = encode(source)
				receipt = encode(admission)
				digest = hash[:]
			case "released-active":
				source.Released = true
				workflow = encode(source)
			case "negative-plus-workflow":
				fence = encode(w)
			}
			p, err := archiveCapacityFromSource(workflow, receipt, fence, digest)
			switch scenario {
			case "active-legacy", "retained", "receipt-without-owner-row":
				if err != nil || p.ReservationRequest != q || p.state != "HELD" || p.charged != 128 {
					t.Fatal(p, err)
				}
			case "closed-with-receipt":
				if err != nil || p.ReservationRequest != q || p.state != "CLOSING" || p.charged != 0 || p.closedGeneration == nil || *p.closedGeneration != 2 {
					t.Fatal(p, err)
				}
			case "negative-fence":
				if err != nil || p.Workflow != w || p.state != "CLOSING" || p.charged != 0 || p.Bytes != 0 {
					t.Fatal(p, err)
				}
			default:
				if err == nil {
					t.Fatal("inconsistent owner snapshot admitted", p)
				}
			}
		})
	}
}
