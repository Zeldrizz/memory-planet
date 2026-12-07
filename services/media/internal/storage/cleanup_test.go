package storage

import (
	"context"
	"testing"

	"memoryplanet/platform/jobs"
)

type terminalCleanupRepository struct {
	CleanupRepository
	state string
}

func (r terminalCleanupRepository) PlanCleanup(context.Context, jobs.Job) (CleanupPlan, error) {
	return CleanupPlan{State: r.state}, nil
}

func TestTerminalCleanupDoesNotAccessBlobStorage(t *testing.T) {
	for _, state := range []string{"COMPLETE", "OBSOLETE"} {
		t.Run(state, func(t *testing.T) {
			// Nil storage and unimplemented repository methods fail the test if
			// a terminal command attempts physical deletion or another receipt.
			cleaner := Cleaner{Repository: terminalCleanupRepository{state: state}}
			if err := cleaner.Handlers()["ATTACHMENT_CLEANUP"](context.Background(), jobs.Job{}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
