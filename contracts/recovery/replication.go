package recovery

import "strings"

// ReplicationTarget identifies one immutable copy lineage, apart from the
// operator's restore attempt and its recovery set.
type ReplicationTarget struct {
	ID           string `json:"id"`
	Epoch        string `json:"epoch"`
	SourceBucket string `json:"source_bucket"`
	Bucket       string `json:"bucket"`
}

func (t ReplicationTarget) Valid() bool {
	return canonicalUUID(t.ID) && canonicalUUID(t.Epoch) &&
		bucketName.MatchString(t.SourceBucket) && bucketName.MatchString(t.Bucket) &&
		t.SourceBucket != t.Bucket && !strings.Contains(t.Bucket, "..") && !strings.Contains(t.SourceBucket, "..")
}

func (t ReplicationTarget) Key(blob string) string { return "restore/" + t.ID + "/blobs/" + blob }

func (t ReplicationTarget) ValidSuccessor(storage StorageTarget, epoch string) bool {
	return t.Valid() && storage.Valid() && storage.ReplicaID != "" && t.Epoch == epoch &&
		t.ID != storage.ReplicaID && t.ID != storage.RestoreID &&
		t.SourceBucket == storage.TargetBucket && t.Bucket != storage.SourceBucket
}
