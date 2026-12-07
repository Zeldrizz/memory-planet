// Package observability adapts committed domain outcomes to process-local metrics.
package observability

import "github.com/prometheus/client_golang/prometheus"

// Resource is bounded by the operations supported by the Memories API.
type Resource string

const (
	Memory Resource = "memory"
	Album  Resource = "album"
	Tag    Resource = "tag"
	Group  Resource = "audience_group"
)

// Creations contains no account identifiers, titles, locations or other user data.
// Counters describe observed committed creations, not the current library size.
type Creations struct {
	counters map[Resource]prometheus.Counter
}

func NewCreations(registry prometheus.Registerer) *Creations {
	metrics := &Creations{counters: make(map[Resource]prometheus.Counter, 4)}
	for resource, description := range map[Resource]struct{ name, help string }{
		Memory: {
			name: "memoryplanet_memories_created_total",
			help: "New memories committed by this API process, excluding idempotent replays.",
		},
		Album: {
			name: "memoryplanet_albums_created_total",
			help: "New albums committed by this API process, excluding idempotent replays.",
		},
		Tag: {
			name: "memoryplanet_tags_created_total",
			help: "New tags committed by this API process, excluding idempotent replays.",
		},
		Group: {
			name: "memoryplanet_audience_groups_created_total",
			help: "New friend audience groups committed by this API process, excluding idempotent replays.",
		},
	} {
		counter := prometheus.NewCounter(prometheus.CounterOpts{
			Name: description.name,
			Help: description.help,
		})
		registry.MustRegister(counter)
		metrics.counters[resource] = counter
	}
	return metrics
}

func (m *Creations) Created(resource Resource) {
	if counter, known := m.counters[resource]; known {
		counter.Inc()
	}
}
