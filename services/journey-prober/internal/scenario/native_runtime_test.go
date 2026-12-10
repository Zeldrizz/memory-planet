package scenario

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"memoryplanet/journey-prober/internal/publicapi"
	"memoryplanet/platform/journey"
)

type nativeProcess struct {
	command *exec.Cmd
	done    chan error
	address string
	stopped bool
}

func (p *nativeProcess) stop(t *testing.T) {
	t.Helper()
	if p.stopped {
		return
	}
	p.stopped = true
	if err := p.command.Process.Signal(syscall.SIGTERM); err != nil {
		p.command.Process.Kill()
	}
	select {
	case err := <-p.done:
		if err != nil {
			t.Fatal("actual prober exited unsuccessfully")
		}
	case <-time.After(8 * time.Second):
		p.command.Process.Kill()
		<-p.done
		t.Fatal("actual prober shutdown deadline")
	}
}
func startNativeRuntime(t *testing.T, ctx context.Context, binary, config, fixture, state string) *nativeProcess {
	t.Helper()
	command := exec.CommandContext(ctx, binary, "run", "--config", config, "--fixture", fixture, "--state", state)
	command.Env = os.Environ()
	output, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = command.Start(); err != nil {
		t.Fatal("cannot start actual prober")
	}
	p := &nativeProcess{command: command, done: make(chan error, 1)}
	go func() { p.done <- command.Wait() }()
	t.Cleanup(func() {
		if !p.stopped {
			p.command.Process.Kill()
			<-p.done
			p.stopped = true
		}
	})
	ready := make(chan string, 1)
	go func() {
		scan := bufio.NewScanner(output)
		for scan.Scan() {
			var record struct {
				Message string `json:"msg"`
				Listen  string `json:"listen"`
			}
			if json.Unmarshal(scan.Bytes(), &record) == nil && record.Message == "journey prober ready" {
				select {
				case ready <- record.Listen:
				default:
				}
			}
		}
	}()
	select {
	case p.address = <-ready:
	case <-time.After(8 * time.Second):
		t.Fatal("actual prober readiness deadline")
	case <-ctx.Done():
		t.Fatal("actual prober context ended")
	}
	return p
}
func nativeMetrics(ctx context.Context, address string) (map[string]*dto.MetricFamily, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, "GET", "http://"+address+"/metrics", nil)
	if err != nil {
		return nil, err
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		return nil, fmt.Errorf("metrics status %d", response.StatusCode)
	}
	parser := expfmt.NewTextParser(model.UTF8Validation)
	return parser.TextToMetricFamilies(io.LimitReader(response.Body, 2<<20))
}
func value(families map[string]*dto.MetricFamily, name string, labels map[string]string) float64 {
	family := families[name]
	if family == nil {
		return 0
	}
	for _, metric := range family.Metric {
		match := true
		for key, want := range labels {
			found := false
			for _, label := range metric.Label {
				if label.GetName() == key && label.GetValue() == want {
					found = true
				}
			}
			match = match && found
		}
		if match {
			if metric.Counter != nil {
				return metric.GetCounter().GetValue()
			}
			if metric.Gauge != nil {
				return metric.GetGauge().GetValue()
			}
			if metric.Histogram != nil {
				return float64(metric.GetHistogram().GetSampleCount())
			}
		}
	}
	return 0
}
func nativeRuntime(t *testing.T, ctx context.Context, origin string, objects []string, owner, reader publicapi.Credentials, b Baseline, f MutationFixture) {
	t.Helper()
	binary := os.Getenv("MP_JOURNEY_PROBER_BINARY")
	if binary == "" {
		t.Fatal("actual prober binary was not supplied")
	}
	dir := t.TempDir()
	config := filepath.Join(dir, "config.json")
	fixture := filepath.Join(dir, "fixture.json")
	state := filepath.Join(dir, "history")
	raw, _ := json.Marshal(map[string]any{"version": 1, "origin": origin, "object_origins": objects, "owner": owner, "reader": reader, "listen": "127.0.0.1:0"})
	if err := os.WriteFile(config, raw, 0600); err != nil {
		t.Fatal(err)
	}
	raw, _ = json.Marshal(map[string]any{"baseline": b, "mutations": f})
	if err := os.WriteFile(fixture, raw, 0600); err != nil {
		t.Fatal(err)
	}
	process := startNativeRuntime(t, ctx, binary, config, fixture, state)
	deadline := time.Now().Add(75 * time.Second)
	for {
		samples, err := nativeMetrics(ctx, process.address)
		if err != nil {
			t.Fatal("actual prober metrics unavailable", err)
		}
		ready := true
		for _, which := range journey.Scenarios() {
			labels := map[string]string{"scenario": string(which)}
			success := map[string]string{"scenario": string(which), "outcome": "success"}
			failure := map[string]string{"scenario": string(which), "outcome": "failure"}
			if value(samples, "memoryplanet_journey_actions_total", failure) > 0 || value(samples, "memoryplanet_journey_preparation_failures_total", labels) > 0 || value(samples, "memoryplanet_journey_blocked_intervals_total", labels) > 0 {
				t.Fatal("healthy native runtime recorded an unsuccessful interval", which)
			}
			if value(samples, "memoryplanet_journey_actions_total", success) < 2 || value(samples, "memoryplanet_journey_seconds", labels) < 2 || value(samples, "memoryplanet_journey_cleanup_pending", labels) > 0 {
				ready = false
			}
		}
		if ready {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("two complete real runtime intervals did not finish")
		}
		select {
		case <-ctx.Done():
			t.Fatal("native runtime deadline")
		case <-time.After(200 * time.Millisecond):
		}
	}
	process.stop(t)
	ledger, err := journey.Open(filepath.Join(state, "availability.db"))
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := ledger.Snapshot()
	ledger.Close()
	if err != nil {
		t.Fatal(err)
	}
	good := map[journey.Scenario]uint64{}
	for _, total := range snapshot.Annual {
		good[total.Scenario] += total.Good
	}
	for _, which := range journey.Scenarios() {
		if good[which] < 1 {
			t.Fatal("completed runtime history did not survive process exit", which)
		}
	}
	restarted := startNativeRuntime(t, ctx, binary, config, fixture, state)
	samples, err := nativeMetrics(ctx, restarted.address)
	if err != nil {
		t.Fatal(err)
	}
	for _, which := range journey.Scenarios() {
		if value(samples, "memoryplanet_journey_probe_good_slots_total", map[string]string{"scenario": string(which)}) < 1 {
			t.Fatal("restart reset calendar totals", which)
		}
	}
	restarted.stop(t)
}

// Exercise the actual preparation command, interrupt it after a real record
// appears, resume its on-disk journal, and prove repeat publication is inert.
func nativePrepare(t *testing.T, ctx context.Context, origin string, objects []string, owner, reader publicapi.Credentials) Fixture {
	t.Helper()
	binary := os.Getenv("MP_JOURNEY_PROBER_BINARY")
	if binary == "" {
		t.Fatal("actual CLI binary missing")
	}
	dir := t.TempDir()
	config := filepath.Join(dir, "config.json")
	fixture := filepath.Join(dir, "fixture.json")
	work := filepath.Join(dir, "preparation.db")
	namespace := uuid.NewString()
	raw, _ := json.Marshal(map[string]any{"version": 1, "origin": origin, "object_origins": objects, "owner": owner, "reader": reader, "listen": "127.0.0.1:0"})
	if err := os.WriteFile(config, raw, 0600); err != nil {
		t.Fatal(err)
	}
	args := []string{"prepare", "--config", config, "--fixture", fixture, "--work", work, "--namespace", namespace}
	first := exec.CommandContext(ctx, binary, args...)
	if err := first.Start(); err != nil {
		t.Fatal("cannot start preparation")
	}
	done := make(chan error, 1)
	go func() { done <- first.Wait() }()
	stopped := false
	defer func() {
		if !stopped {
			first.Process.Kill()
			<-done
		}
	}()
	client, err := publicapi.New(publicapi.Options{Origin: origin, Credentials: owner})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err = client.Authenticate(ctx); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(25 * time.Second)
	for {
		var page struct {
			Items []struct {
				ID string `json:"id"`
			} `json:"items"`
		}
		if _, err = client.JSON(ctx, "GET", "/api/v1/memories?owner=me&author_id="+owner.UserID+"&q="+namespace+"&limit=100", nil, &page, publicapi.Call{}); err != nil {
			t.Fatal(err)
		}
		if len(page.Items) > 0 {
			if _, err = os.Stat(fixture); err == nil {
				t.Fatal("preparation finished before interruption check")
			}
			if err = first.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			select {
			case <-done:
				stopped = true
			case <-time.After(8 * time.Second):
				t.Fatal("preparation interruption deadline")
			}
			break
		}
		select {
		case <-done:
			stopped = true
			t.Fatal("preparation ended before record checkpoint")
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("preparation did not create its first record")
		}
		select {
		case <-ctx.Done():
			t.Fatal("preparation context deadline")
		case <-time.After(30 * time.Millisecond):
		}
	}
	resumed := exec.CommandContext(ctx, binary, args...)
	if err = resumed.Run(); err != nil {
		t.Fatal("actual interrupted preparation did not resume")
	}
	raw, err = os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	var result Fixture
	if json.Unmarshal(raw, &result) != nil || result.Validate() != nil {
		t.Fatal("actual prepared fixture invalid")
	}
	previous := append([]byte(nil), raw...)
	if err = exec.CommandContext(ctx, binary, args...).Run(); err != nil {
		t.Fatal("repeat preparation failed")
	}
	raw, err = os.ReadFile(fixture)
	if err != nil || !bytes.Equal(raw, previous) {
		t.Fatal("repeat preparation replaced immutable fixture")
	}
	var page struct {
		Items []json.RawMessage `json:"items"`
		Next  string            `json:"next_cursor"`
	}
	if _, err = client.JSON(ctx, "GET", "/api/v1/memories?owner=me&author_id="+owner.UserID+"&q="+namespace+"&limit=100", nil, &page, publicapi.Call{}); err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != LibraryPageSize+1 || page.Next != "" {
		t.Fatal("interrupted or repeated preparation duplicated records")
	}
	return result
}
