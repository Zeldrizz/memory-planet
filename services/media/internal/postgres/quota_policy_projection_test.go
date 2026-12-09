package postgres

import (
	"math"
	"testing"

	wire "memoryplanet/contracts/administration"
	"memoryplanet/platform/fault"
)

func TestPolicyProjectionRejectsInvalidAdmissionBeforeRouting(t *testing.T) {
	valid := wire.Admission{ID: "00000000-0000-4000-8000-000000000002", State: "ACCEPTED", BindingHash: make([]byte, 32),
		Command: wire.Command{ActorID: "adfc0d35-6c8a-40b3-a994-ce91a4ad7e93", Action: "quota.default", ExpectedVersion: 7, Change: wire.Change{LimitBytes: 4096}}}
	for _, mutate := range []func(*wire.Admission){
		func(a *wire.Admission) { a.ID = "" }, func(a *wire.Admission) { a.Command.ActorID = "invalid" },
		func(a *wire.Admission) { a.BindingHash = make([]byte, 31) }, func(a *wire.Admission) { a.Command.Action = "quota.override" },
		func(a *wire.Admission) { a.Command.TargetID = a.ID }, func(a *wire.Admission) { a.Command.ExpectedVersion = 0 },
		func(a *wire.Admission) { a.Command.ExpectedVersion = math.MaxInt64 }, func(a *wire.Admission) { a.Command.Change.LimitBytes = -1 },
		func(a *wire.Admission) { a.Command.Change.LimitBytes = 1<<50 + 1 }, func(a *wire.Admission) { a.Command.Change.UseDefault = true },
	} {
		changed := valid
		mutate(&changed)
		out, err := (&RoutedRepository{}).ProjectQuotaPolicy(t.Context(), "shard-b", changed)
		if fault.Code(err) != "invalid_request" || out != (wire.Policy{}) {
			t.Fatal(out, err)
		}
	}
}
