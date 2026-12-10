package events

// RestoreKnownType is an explicit compatibility boundary. Supporting a new
// event requires an authoritative recovery path before its schema is accepted.
func RestoreKnownType(producer, kind string) bool {
	switch producer {
	case "identity":
		switch kind {
		case "identity.account.provisioning.v1",
			"identity.account.provisioned.v1",
			"identity.account.profile_updated.v1",
			"identity.account.auth_changed.v1",
			"identity.account.deletion_requested.v1",
			"identity.account.deleted.v1",
			"identity.admin.command_completed.v1":
			return true
		}
	case "memories":
		// Binding is derived from the logical/physical attachment graph, which
		// is independently reconciled before activation. Old outbox bytes stay
		// in their original epoch; accepting the history does not replay them.
		return kind == "memories.owner.changed.v1" || kind == "memories.attachment.bound.v1"
	case "media":
		switch kind {
		case "media.asset.changed.v1",
			"media.asset.ready.v1",
			"media.asset.failed.v1",
			"media.quota_command.completed.v1":
			return true
		}
	}
	return false
}
