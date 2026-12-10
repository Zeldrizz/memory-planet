package recoveryset

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// PostgresValues overlays the data chart with an isolated recovery installation.
// It contains only references to operator-provisioned Secrets.
type PostgresValues struct {
	PostgreSQL PostgresRecoveryValues `json:"postgresql"`
}

type PostgresRecoveryValues struct {
	Instances    int                   `json:"instances"`
	Synchronous  bool                  `json:"synchronous"`
	AntiAffinity bool                  `json:"antiAffinity"`
	Backup       RecoveryBackupValues  `json:"backup"`
	Recovery     RecoveryClusterValues `json:"recovery"`
}

type RecoveryBackupValues struct {
	Enabled bool `json:"enabled"`
}

type RecoveryClusterValues struct {
	SetID        string                   `json:"setID"`
	TargetEpoch  string                   `json:"targetEpoch"`
	BackupBucket string                   `json:"backupBucket"`
	Clusters     map[string]RecoveryShard `json:"clusters"`
}

type RecoveryShard struct {
	SourceServer string `json:"sourceServer"`
	OriginPrefix string `json:"originPrefix"`
	BackupID     string `json:"backupID"`
	TargetName   string `json:"targetName"`
	TargetTLI    uint32 `json:"targetTLI"`
	DatabaseID   string `json:"databaseID"`
	SystemID     string `json:"systemID"`
}

func (v Verified) PostgresValues(ctx context.Context, evidenceDirectory string) (PostgresValues, error) {
	m := v.manifest
	if v.digest == "" || m.Version != VerifiedPointVersion || len(m.Objects.Sections) == 0 {
		return PostgresValues{}, errors.New("signed set with database cuts and per-shard Media inventories required")
	}
	if _, err := VerifyEvidence(ctx, m, evidenceDirectory); err != nil {
		return PostgresValues{}, err
	}
	out := PostgresValues{PostgreSQL: PostgresRecoveryValues{
		Instances: 1,
		Recovery: RecoveryClusterValues{SetID: m.ID, TargetEpoch: m.TargetEpoch,
			BackupBucket: m.BackupBucket, Clusters: make(map[string]RecoveryShard, len(m.Databases))},
	}}
	for _, d := range m.Databases {
		ordinal, found := strings.CutPrefix(d.Shard.ID, d.Shard.Service+"-")
		index, err := strconv.Atoi(ordinal)
		if !found || err != nil || index < 0 || index >= 4096 || ordinal != fmt.Sprintf("%02d", index) {
			return PostgresValues{}, errors.New("manifest shard names do not match the data chart")
		}
		cluster := "pg-" + d.Shard.ID
		if _, exists := out.PostgreSQL.Recovery.Clusters[cluster]; exists {
			return PostgresValues{}, errors.New("duplicate PostgreSQL recovery cluster")
		}
		out.PostgreSQL.Recovery.Clusters[cluster] = RecoveryShard{
			SourceServer: d.ServerName, OriginPrefix: d.DestinationPrefix, BackupID: d.BackupID,
			TargetName: d.RestorePoint, TargetTLI: d.Timeline, DatabaseID: d.Shard.DatabaseID, SystemID: d.SystemID,
		}
	}
	return out, nil
}

func (v RecoveryClusterValues) Namespace() string {
	return "mp-restore-" + strings.ReplaceAll(v.SetID, "-", "")
}
