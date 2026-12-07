package config

import (
	"errors"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"time"
)

// SLIDemo affects only the memory-read route in an explicitly enabled local run.
// It does not expose a control endpoint or accept parameters from HTTP clients.
type SLIDemo struct {
	Enabled      bool
	FailureEvery uint64
	Delay        time.Duration
}

func loadSLIDemo(origin *url.URL) (SLIDemo, error) {
	var demo SLIDemo
	var err error

	if value := os.Getenv("MP_SLI_DEMO_ENABLED"); value != "" {
		demo.Enabled, err = strconv.ParseBool(value)
		if err != nil {
			return demo, errors.New("invalid MP_SLI_DEMO_ENABLED")
		}
	}
	if value := os.Getenv("MP_SLI_DEMO_FAILURE_EVERY"); value != "" {
		demo.FailureEvery, err = strconv.ParseUint(value, 10, 64)
		if err != nil {
			return demo, errors.New("invalid MP_SLI_DEMO_FAILURE_EVERY")
		}
	}
	if value := os.Getenv("MP_SLI_DEMO_DELAY"); value != "" {
		demo.Delay, err = time.ParseDuration(value)
		if err != nil || demo.Delay < 0 || demo.Delay > 5*time.Second {
			return demo, errors.New("MP_SLI_DEMO_DELAY must be between 0s and 5s")
		}
	}

	if !demo.Enabled {
		if demo.FailureEvery != 0 || demo.Delay != 0 {
			return demo, errors.New("SLI demo parameters require MP_SLI_DEMO_ENABLED")
		}
		return demo, nil
	}

	address, _ := netip.ParseAddr(origin.Hostname())
	local := origin.Hostname() == "localhost" || address.IsLoopback()
	if origin.Scheme != "http" || !local {
		return demo, errors.New("SLI demo requires a loopback HTTP public origin")
	}

	return demo, nil
}
