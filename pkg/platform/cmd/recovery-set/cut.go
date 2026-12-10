package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/errgroup"

	"memoryplanet/platform/diagnostics"
	"memoryplanet/platform/recovery"
	"memoryplanet/platform/recoveryset"
	"memoryplanet/platform/shards"
)

type cutConfig struct {
	TopologyPath string            `json:"topology_path"`
	Catalogues   map[string]string `json:"migration_catalogues"`
	SetID        string            `json:"set_id"`
	BarrierEpoch int64             `json:"barrier_epoch"`
	EvidenceDir  string            `json:"evidence_dir"`
}

type cutPrimary struct {
	recoveryset.CutScope
	catalogue *shards.Catalog
	directory string
}

type pointReference struct {
	Shard recoveryset.Shard  `json:"shard"`
	Proof recoveryset.Object `json:"cut_proof"`
}

func runCut(parent context.Context, args []string, output io.Writer) error {
	if len(args) == 0 || args[0] != "freeze" && args[0] != "mark" && args[0] != "thaw" {
		return errors.New("use recovery-set cut freeze, mark or thaw")
	}
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	configPath := flags.String("config", "", "private cut configuration")
	timeout := flags.Duration("timeout", 10*time.Minute, "total deadline for this step")
	if err := flags.Parse(args[1:]); err != nil || flags.NArg() != 0 || *configPath == "" || *timeout <= 0 {
		return errors.New("private cut configuration and positive timeout required")
	}
	ctx, cancel := context.WithTimeout(parent, *timeout)
	defer cancel()
	var config cutConfig
	if err := recoveryset.DecodePrivate(*configPath, &config); err != nil {
		return err
	}
	primaries, err := config.primaries()
	if err != nil {
		return err
	}
	if args[0] == "mark" {
		return markCut(ctx, config, primaries, output)
	}
	freeze := args[0] == "freeze"
	if err = eachPrimary(ctx, primaries, func(ctx context.Context, conn *pgx.Conn, p cutPrimary, _ int) error {
		_, err := recoveryset.SetDatabaseCut(ctx, conn, p.CutScope, freeze)
		return err
	}); err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(map[string]any{
		"set_id": config.SetID, "barrier_epoch": config.BarrierEpoch, "databases": len(primaries),
		"source_sql_frozen": freeze,
	})
}

func (cfg cutConfig) primaries() ([]cutPrimary, error) {
	if !(recovery.Fence{SetID: cfg.SetID, Epoch: cfg.BarrierEpoch}).Valid() {
		return nil, errors.New("valid cut set and barrier epoch required")
	}
	var topology recoveryset.Topology
	if err := recoveryset.DecodePrivate(cfg.TopologyPath, &topology); err != nil {
		return nil, err
	}
	if topology.Validate() != nil {
		return nil, errors.New("invalid independent topology")
	}
	type loaded struct {
		catalogue *shards.Catalog
		directory string
	}
	byOwner := make(map[string]loaded, len(cfg.Catalogues))
	for owner, path := range cfg.Catalogues {
		catalogue, directory, err := shards.Load(path)
		if err != nil || catalogue.Service() != owner || catalogue.Epoch() != topology.SourceEpoch {
			return nil, fmt.Errorf("invalid migration catalogue for %s", owner)
		}
		byOwner[owner] = loaded{catalogue, directory}
	}
	expected := make(map[string]map[string]bool)
	out := make([]cutPrimary, 0, len(topology.Shards))
	for _, shard := range topology.Shards {
		loaded, ok := byOwner[shard.Service]
		if !ok {
			return nil, errors.New("missing migration catalogue")
		}
		if expected[shard.Service] == nil {
			expected[shard.Service] = map[string]bool{}
		}
		expected[shard.Service][shard.ID] = true
		out = append(out, cutPrimary{
			CutScope: recoveryset.CutScope{Shard: shard, SourceEpoch: topology.SourceEpoch,
				SetID: cfg.SetID, BarrierEpoch: cfg.BarrierEpoch},
			catalogue: loaded.catalogue, directory: loaded.directory,
		})
	}
	for owner, loaded := range byOwner {
		endpoints := loaded.catalogue.Endpoints()
		if len(endpoints) != len(expected[owner]) {
			return nil, errors.New("migration catalogue contains a different set of primaries")
		}
		for _, endpoint := range endpoints {
			if !expected[owner][endpoint.ID] {
				return nil, errors.New("migration catalogue contains an unexpected primary")
			}
		}
	}
	return out, nil
}

func eachPrimary(ctx context.Context, primaries []cutPrimary, work func(context.Context, *pgx.Conn, cutPrimary, int) error) error {
	group, operation := errgroup.WithContext(ctx)
	group.SetLimit(4)
	for index, primary := range primaries {
		group.Go(func() error {
			if err := operation.Err(); err != nil {
				return err
			}
			err := withPrimary(operation, primary, func(conn *pgx.Conn) error {
				return work(operation, conn, primary, index)
			})
			if err != nil {
				return fmt.Errorf("%s/%s: %s", primary.Shard.Service, primary.Shard.ID, diagnostics.Cause(err))
			}
			return nil
		})
	}
	return group.Wait()
}

func withPrimary(ctx context.Context, primary cutPrimary, work func(*pgx.Conn) error) error {
	dsn, err := shards.EndpointDSN(primary.catalogue, primary.directory, primary.Shard.ID)
	if err != nil {
		return err
	}
	conn, err := shards.OpenMigration(ctx, dsn, primary.Shard.Service)
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_ = conn.Close(cleanup)
	}()
	role := pgx.Identifier{"mp_" + primary.Shard.Service + "_owner"}.Sanitize()
	if _, err = conn.Exec(ctx, "SET ROLE "+role); err != nil {
		return err
	}
	return work(conn)
}

func markCut(ctx context.Context, cfg cutConfig, primaries []cutPrimary, output io.Writer) error {
	info, err := os.Lstat(cfg.EvidenceDir)
	if err != nil || !filepath.IsAbs(cfg.EvidenceDir) || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return errors.New("absolute private evidence directory required")
	}
	verify := func(ctx context.Context, conn *pgx.Conn, p cutPrimary, _ int) error {
		return recoveryset.VerifyFrozenDatabase(ctx, conn, p.CutScope)
	}
	if err = eachPrimary(ctx, primaries, verify); err != nil {
		return err
	}
	points := make([]recoveryset.DatabasePoint, len(primaries))
	if err = eachPrimary(ctx, primaries, func(ctx context.Context, conn *pgx.Conn, p cutPrimary, index int) error {
		point, err := recoveryset.MarkDatabasePoint(ctx, conn, p.CutScope)
		points[index] = point
		return err
	}); err != nil {
		return err
	}
	if err = eachPrimary(ctx, primaries, verify); err != nil {
		return err
	}
	first := points[0].FrozenAt
	refs := make([]pointReference, 0, len(points))
	for _, point := range points {
		if point.FrozenAt.Before(first) {
			first = point.FrozenAt
		}
		ref, err := publishPoint(cfg.EvidenceDir, point)
		if err != nil {
			return err
		}
		refs = append(refs, pointReference{Shard: point.Scope.Shard, Proof: ref})
	}
	return json.NewEncoder(output).Encode(map[string]any{
		"set_id": cfg.SetID, "barrier_epoch": cfg.BarrierEpoch, "cut_at": first, "points": refs,
	})
}

func publishPoint(directory string, point recoveryset.DatabasePoint) (recoveryset.Object, error) {
	ref := recoveryset.Object{Key: "recovery/" + point.Scope.SetID + "/postgres/" +
		point.Scope.Shard.Service + "/" + point.Scope.Shard.ID + "/point.json"}
	path := filepath.Join(directory, ref.Key)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return ref, err
	}
	if err := recoveryset.Publish(path, point); err != nil {
		var previous recoveryset.DatabasePoint
		if recoveryset.DecodePrivate(path, &previous) != nil || previous != point {
			return ref, err
		}
	}
	raw, err := recoveryset.ReadPrivate(path)
	if err != nil {
		return ref, err
	}
	sum := sha256.Sum256(raw)
	ref.Bytes, ref.SHA256 = uint64(len(raw)), hex.EncodeToString(sum[:])
	return ref, nil
}
