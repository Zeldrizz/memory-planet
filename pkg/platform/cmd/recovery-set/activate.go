package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/recoveryset"
)

type activationConfig struct {
	recoveryset.ActivationEvidence
	PlanPath string            `json:"plan_path"`
	Configs  map[string]string `json:"primary_configs"`
	Binaries string            `json:"binary_directory"`
	Receipts string            `json:"receipt_directory"`
}

type activationStep struct{ action, stage string }

func runActivation(parent context.Context, args []string, output io.Writer) error {
	flags := flag.NewFlagSet("activate", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	config := flags.String("config", "", "private configuration for all physical primaries")
	confirmOnly := flags.Bool("confirm-only", false, "inspect every primary against already saved ENABLED receipts without altering database state")
	catalogues := flags.String("catalogue-config", "", "private source catalogues and passwords for the recovered SQL endpoints")
	catalogueOutput := flags.String("catalogue-output", "", "new private Kubernetes Secret list for confirmed primaries")
	verifyPoolers := flags.Bool("verify-poolers", false, "verify application routes through the recovered transaction poolers")
	timeout := flags.Duration("timeout", 30*time.Minute, "total deadline for database activation")
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 || *config == "" || *timeout <= 0 {
		return errors.New("private activation configuration and positive timeout required")
	}
	buildCatalogues := *catalogueOutput != ""
	if (buildCatalogues || *verifyPoolers) != (*catalogues != "") ||
		*catalogues != "" && !*confirmOnly || buildCatalogues && *verifyPoolers {
		return errors.New("use --confirm-only and --catalogue-config with exactly one of --catalogue-output and --verify-poolers")
	}
	ctx, cancel := context.WithTimeout(parent, *timeout)
	defer cancel()
	var cfg activationConfig
	if err := recoveryset.DecodePrivate(*config, &cfg); err != nil {
		return err
	}
	var plan wire.ActivationPlan
	if err := recoveryset.DecodePrivate(cfg.PlanPath, &plan); err != nil {
		return err
	}
	if _, err := plan.Digest(); err != nil {
		return err
	}
	verified, err := recoveryset.OpenVerified(cfg.VerifyInput)
	if err != nil {
		return err
	}
	if err = verified.AuthorizeActivation(ctx, plan, cfg.EvidenceDir); err != nil {
		return err
	}
	keys, err := activationInputs(cfg, plan.Layout)
	if err != nil {
		return err
	}
	if *confirmOnly {
		path := filepath.Join(cfg.Receipts, plan.Stamp.RestoreID+"-enable.json")
		saved, err := readStep(path, plan, "ENABLED")
		if err != nil {
			return err
		}
		fresh, err := runPrimaryCommands(ctx, cfg, plan, keys, activationStep{"confirm", "ENABLED"}, saved)
		if err != nil {
			return err
		}
		result := map[string]any{
			"restore_id": plan.Stamp.RestoreID, "confirmed_primaries": len(fresh), "application_opened": false,
		}
		if *catalogues != "" {
			var inputs recoveryset.RuntimeCatalogueConfig
			if err := recoveryset.DecodePrivate(*catalogues, &inputs); err != nil {
				return err
			}
			if *verifyPoolers {
				count, err := verified.VerifyRuntimePoolers(ctx, plan, fresh, inputs)
				if err != nil {
					return err
				}
				result["verified_poolers"] = count
			} else {
				bundle, err := verified.RuntimeCatalogues(plan, fresh, inputs)
				if err != nil {
					return err
				}
				if err := recoveryset.Publish(*catalogueOutput, bundle); err != nil {
					return err
				}
			}
		}
		return json.NewEncoder(output).Encode(result)
	}
	var receipts map[string]wire.ActivationReceipt
	for _, step := range []activationStep{{"prepare", "PREPARED"}, {"release", "RELEASED"}, {"enable", "ENABLED"}} {
		receipts, err = collectStep(ctx, cfg, plan, keys, step, receipts)
		if err != nil {
			return err
		}
	}
	return json.NewEncoder(output).Encode(map[string]any{
		"restore_id": plan.Stamp.RestoreID, "enable_receipts": len(receipts), "application_opened": false,
	})
}

func activationInputs(cfg activationConfig, layout *wire.ActivationLayout) ([]string, error) {
	info, err := os.Lstat(cfg.Receipts)
	if err != nil || !filepath.IsAbs(cfg.Receipts) || !info.IsDir() || info.Mode().Perm()&0077 != 0 ||
		!filepath.IsAbs(cfg.Binaries) || len(cfg.Configs) != len(layout.Primaries) {
		return nil, errors.New("private receipt directory, absolute binary directory and exact primary configs required")
	}
	keys := make([]string, 0, len(layout.Primaries))
	for key, primary := range layout.Primaries {
		path := cfg.Configs[key]
		config, err := os.Lstat(path)
		if err != nil || !filepath.IsAbs(path) || !config.Mode().IsRegular() || config.Mode().Perm()&0077 != 0 {
			return nil, fmt.Errorf("private configuration required for %s", key)
		}
		binary, err := os.Stat(activationBinary(cfg, primary))
		if err != nil || !binary.Mode().IsRegular() || binary.Mode().Perm()&0100 == 0 {
			return nil, fmt.Errorf("activation executable required for %s", primary.Owner)
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys, nil
}

func activationBinary(cfg activationConfig, primary wire.ActivationShard) string {
	return filepath.Join(cfg.Binaries, primary.Owner+"-restore-activate")
}

func collectStep(ctx context.Context, cfg activationConfig, plan wire.ActivationPlan, keys []string, step activationStep, previous map[string]wire.ActivationReceipt) (map[string]wire.ActivationReceipt, error) {
	path := filepath.Join(cfg.Receipts, plan.Stamp.RestoreID+"-"+step.action+".json")
	saved, err := readStep(path, plan, step.stage)
	if err == nil {
		return saved, nil
	}
	if _, statErr := os.Lstat(path); !errors.Is(statErr, os.ErrNotExist) {
		return nil, fmt.Errorf("invalid saved %s receipts: %w", step.action, err)
	}
	found, err := runPrimaryCommands(ctx, cfg, plan, keys, step, previous)
	if err != nil {
		return nil, err
	}
	if err = recoveryset.Publish(path, found); err != nil {
		saved, readErr := readStep(path, plan, step.stage)
		if readErr != nil {
			return nil, fmt.Errorf("publish %s receipts: %w", step.action, err)
		}
		return saved, nil
	}
	return found, nil
}

func runPrimaryCommands(ctx context.Context, cfg activationConfig, plan wire.ActivationPlan, keys []string, step activationStep, previous map[string]wire.ActivationReceipt) (map[string]wire.ActivationReceipt, error) {
	input, err := json.Marshal(wire.ActivationCommand{Action: step.action, Plan: plan, Receipts: previous})
	if err != nil {
		return nil, err
	}
	found := make(map[string]wire.ActivationReceipt, len(keys))
	var lock sync.Mutex
	group, operation := errgroup.WithContext(ctx)
	group.SetLimit(4)
	for _, key := range keys {
		group.Go(func() error {
			command := exec.CommandContext(operation, activationBinary(cfg, plan.Layout.Primaries[key]), "--config", cfg.Configs[key])
			command.Stdin = bytes.NewReader(input)
			raw, err := command.Output()
			if err != nil {
				return fmt.Errorf("%s refused %s: %w", key, step.action, err)
			}
			var reply wire.ActivationReply
			if err = recoveryset.Decode(bytes.NewReader(raw), &reply); err != nil || reply.ApplicationOpened {
				return fmt.Errorf("invalid %s reply from %s", step.action, key)
			}
			lock.Lock()
			found[key] = reply.Receipt
			lock.Unlock()
			return nil
		})
	}
	if err = group.Wait(); err != nil {
		return nil, err
	}
	if err = plan.CheckReceipts(found, step.stage); err != nil {
		return nil, err
	}
	return found, nil
}

func readStep(path string, plan wire.ActivationPlan, stage string) (map[string]wire.ActivationReceipt, error) {
	var receipts map[string]wire.ActivationReceipt
	if err := recoveryset.DecodePrivate(path, &receipts); err != nil {
		return nil, err
	}
	if err := plan.CheckReceipts(receipts, stage); err != nil {
		return nil, err
	}
	return receipts, nil
}
