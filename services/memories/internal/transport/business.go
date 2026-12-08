package transport

import (
	"net/http"

	"memoryplanet/memories/internal/memory"
	"memoryplanet/memories/internal/observability"
)

// CreationObserver records only outcomes whose outer request transaction committed.
type CreationObserver interface {
	Created(observability.Resource)
}

// Defer observation until authenticated() has completed the repository boundary.
// Replayed commands keep their 201 response but must not count as new resources.
func created(w http.ResponseWriter, result memory.Mutation, resource observability.Resource) {
	if result.Status != http.StatusCreated || result.Replayed {
		return
	}
	if response, ok := w.(*bufferedResponse); ok {
		response.created = resource
	}
}
