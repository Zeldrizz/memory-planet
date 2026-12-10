package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"strconv"
	"time"

	"github.com/nats-io/nats.go"

	wire "memoryplanet/contracts/recovery"
	"memoryplanet/platform/events"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/recoveryset"
)

type brokerPreparation struct {
	recoveryset.ActivationEvidence
	PlanPath    string `json:"plan_path"`
	Certificate string `json:"certificate_file"`
	PrivateKey  string `json:"private_key_file"`
	CA          string `json:"ca_file"`
	Replicas    int    `json:"stream_replicas"`
	MaxBytes    int64  `json:"stream_max_bytes"`
}

func prepareBroker(parent context.Context, args []string, output io.Writer) error {
	flags := flag.NewFlagSet("prepare-broker", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	configPath := flags.String("config", "", "private recovery broker configuration")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *configPath == "" {
		return errors.New("private broker preparation configuration required")
	}
	var config brokerPreparation
	if err := recoveryset.DecodePrivate(*configPath, &config); err != nil {
		return err
	}
	policy, err := events.ParseStreamPolicy(strconv.Itoa(config.Replicas), strconv.FormatInt(config.MaxBytes, 10))
	if err != nil {
		return err
	}
	var plan wire.BrokerPlan
	if err := recoveryset.DecodePrivate(config.PlanPath, &plan); err != nil {
		return err
	}
	verified, err := recoveryset.OpenVerified(config.VerifyInput)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, 45*time.Second)
	defer cancel()
	endpoint, err := verified.AuthorizeBroker(ctx, plan, config.EvidenceDir)
	if err != nil {
		return err
	}
	tls, err := identitytls.Client(identitytls.Files{
		Certificate: config.Certificate, Key: config.PrivateKey, CA: config.CA,
	}, "nats")
	if err != nil {
		return err
	}
	conn, js, err := events.Connect(endpoint, nats.Secure(tls), nats.NoReconnect(),
		nats.IgnoreDiscoveredServers(), nats.CustomInboxPrefix("_INBOX.operator"))
	if err != nil {
		return err
	}
	defer conn.Close()
	receipt, err := events.PrepareRestoreBroker(ctx, js, plan, policy)
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(receipt)
}
