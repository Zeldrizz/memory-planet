package candidatecache

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/redis/go-redis/v9"
)

type cacheProtocolError string

func (e cacheProtocolError) Error() string { return string(e) }
func (e cacheProtocolError) RedisError()   {}

func TestTopologyRefreshDistinguishesRoutingFromCommandErrors(t *testing.T) {
	for _, test := range []struct {
		name    string
		err     error
		refresh bool
	}{
		{"success", nil, false}, {"miss", redis.Nil, false},
		{"caller canceled", context.Canceled, false},
		{"budget exceeded", context.DeadlineExceeded, true},
		{"disconnected", io.EOF, true}, {"truncated connection", io.ErrUnexpectedEOF, true},
		{"dial failed", &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}, true},
		{"unhealthy topology", redis.ErrClusterTopologyUnhealthy, true},
		{"moved", cacheProtocolError("MOVED 1000 localhost:6379"), true},
		{"migration", cacheProtocolError("ASK 1000 localhost:6380"), true},
		{"cluster unavailable", cacheProtocolError("CLUSTERDOWN The cluster is down"), true},
		{"demoted primary", cacheProtocolError("READONLY You can't write against a read only replica"), true},
		{"master unavailable", cacheProtocolError("MASTERDOWN Link with MASTER is down"), true},
		{"unauthorized", cacheProtocolError("NOPERM no permissions"), false},
		{"bad credentials", cacheProtocolError("WRONGPASS invalid credentials"), false},
		{"wrong value type", cacheProtocolError("WRONGTYPE incorrect key type"), false},
		{"pool saturated", redis.ErrPoolTimeout, false},
		{"closed client", redis.ErrClosed, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := topologyMayHaveChanged(test.err); got != test.refresh {
				t.Fatalf("refresh = %t, want %t", got, test.refresh)
			}
			if test.err != nil {
				if got := topologyMayHaveChanged(fmt.Errorf("cache: %w", test.err)); got != test.refresh {
					t.Fatalf("wrapped error refresh = %t, want %t", got, test.refresh)
				}
			}
		})
	}
}
