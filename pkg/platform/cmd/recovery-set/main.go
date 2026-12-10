// Command recovery-set collects PostgreSQL cuts and signs or verifies the
// recovery inventory. Application activation remains a separate operation.
package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"memoryplanet/platform/recoveryset"
)

func decodeFile(path string, value any) error {
	raw, err := recoveryset.ReadPrivate(path)
	if err != nil {
		return err
	}
	return recoveryset.Decode(bytes.NewReader(raw), value)
}

func keyFile(path string, private bool) (any, error) {
	raw, err := recoveryset.ReadPrivate(path)
	if err != nil {
		return nil, err
	}
	block, rest := pem.Decode(raw)
	if block == nil || len(bytes.TrimSpace(rest)) != 0 || len(block.Headers) != 0 {
		return nil, errors.New("one PEM key required")
	}
	if private {
		value, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		key, ok := value.(ed25519.PrivateKey)
		if err != nil || !ok || block.Type != "PRIVATE KEY" {
			return nil, errors.New("Ed25519 PKCS8 private key required")
		}
		return key, nil
	}
	value, err := x509.ParsePKIXPublicKey(block.Bytes)
	key, ok := value.(ed25519.PublicKey)
	if err != nil || !ok || block.Type != "PUBLIC KEY" {
		return nil, errors.New("Ed25519 PKIX public key required")
	}
	return key, nil
}

func run(ctx context.Context, args []string, output io.Writer) error {
	if len(args) > 0 {
		switch args[0] {
		case "cut":
			return runCut(ctx, args[1:], output)
		case "activate":
			return runActivation(ctx, args[1:], output)
		case "prepare-primary":
			return preparePrimary(ctx, args[1:], output)
		case "prepare-broker":
			return prepareBroker(ctx, args[1:], output)
		case "postgres-values":
			return postgresValues(ctx, args[1:], output)
		}
	}
	if len(args) == 0 || args[0] != "seal" && args[0] != "verify" {
		return errors.New("use recovery-set cut, seal, verify, postgres-values, prepare-primary, prepare-broker or activate")
	}
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	topologyPath := flags.String("topology", "", "independently retained private inventory")
	inputPath := flags.String("input", "", "private recovery manifest or signed set")
	keyPath := flags.String("key", "", "private PEM key file")
	keyID := flags.String("key-id", "", "pinned signer identity")
	at := flags.String("incident-time", "", "incident UTC time, RFC3339; cut must be within fifteen minutes")
	evidence := flags.String("evidence-dir", "", "private root of the actual referenced evidence files")
	destination := flags.String("output", "", "new private absolute output path; seal only")
	if flags.Parse(args[1:]) != nil || flags.NArg() != 0 || *topologyPath == "" || *inputPath == "" || *keyPath == "" || *keyID == "" || *at == "" || *evidence == "" {
		return errors.New("topology, input, key, key-id, incident-time and evidence-dir required")
	}
	incident, err := time.Parse(time.RFC3339, *at)
	if err != nil {
		return errors.New("invalid incident time")
	}
	var topology recoveryset.Topology
	if err = decodeFile(*topologyPath, &topology); err != nil || topology.Validate() != nil {
		return errors.New("invalid independent topology")
	}
	if args[0] == "seal" {
		if *destination == "" {
			return errors.New("seal requires a new output file")
		}
		var manifest recoveryset.Manifest
		if err = decodeFile(*inputPath, &manifest); err != nil {
			return err
		}
		value, err := keyFile(*keyPath, true)
		if err != nil {
			return err
		}
		if _, err = recoveryset.VerifyEvidence(ctx, manifest, *evidence); err != nil {
			return err
		}
		signed, err := recoveryset.Seal(manifest, topology, incident, *keyID, value.(ed25519.PrivateKey))
		if err != nil {
			return err
		}
		if err = recoveryset.Publish(*destination, signed); err != nil {
			return err
		}
		return json.NewEncoder(output).Encode(map[string]any{"sealed": true, "set_id": manifest.ID, "application_opened": false})
	}
	if *destination != "" {
		return errors.New("verify does not create an output file")
	}
	var signed recoveryset.Signed
	if err = decodeFile(*inputPath, &signed); err != nil {
		return err
	}
	value, err := keyFile(*keyPath, false)
	if err != nil {
		return err
	}
	digest, err := signed.Verify(topology, incident, map[string]ed25519.PublicKey{*keyID: value.(ed25519.PublicKey)})
	if err != nil {
		return err
	}
	files, err := recoveryset.VerifyEvidence(ctx, signed.Manifest, *evidence)
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(map[string]any{"evidence_files_verified": files, "metadata_verified": true, "set_id": signed.Manifest.ID, "sha256": digest, "application_opened": false, "physical_restore_verified": false})
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "recovery set refused:", err)
		os.Exit(1)
	}
}
