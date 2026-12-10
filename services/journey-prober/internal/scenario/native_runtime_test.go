package scenario

import (
	"bufio"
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
