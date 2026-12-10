package events

const (
	DiscoveryConsumerName      = "discovery-projector-v1"
	MemoriesMediaConsumerName  = "memories-media-events-v1"
	MediaLifecycleConsumerName = "media-lifecycle-v1"
)

// Subscription is the closed application topology, shared by normal startup
// and recovery. Returning a value prevents mutation of a global definition.
type Subscription struct{ Owner, Name, Event string }

func ApplicationSubscriptions() [3]Subscription {
	return [3]Subscription{
		{Owner: "discovery", Name: DiscoveryConsumerName, Event: "memories.owner.changed.v1"},
		{Owner: "memories", Name: MemoriesMediaConsumerName, Event: "media.asset.ready.v1"},
		{Owner: "media", Name: MediaLifecycleConsumerName, Event: "memories.attachment.bound.v1"},
	}
}

func (s Subscription) Subject(epoch string) string { return "mp." + epoch + "." + s.Event }
