package journal

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/servicehttp"
)

var errReplicaTimeout = errors.New("journal replica request timed out")

const replicaRequestTimeout = 150 * time.Millisecond

var regionName = regexp.MustCompile(`^[a-z][a-z0-9-]{0,46}$`)

type ReplicaConfig struct {
	Region   string `json:"region"`
	Identity string `json:"identity"`
	Endpoint string `json:"endpoint"`
}

type ReplicatedConfig struct {
	Replicas []ReplicaConfig `json:"replicas"`
}

type remoteReplica struct {
	configuration ReplicaConfig
	client        *http.Client
}

// OpenReplicated accepts two distinct authenticated replica identities in two
// distinct regions. Terraform must place them on independent regional volumes;
// a configuration label alone is not proof of physical regional independence.
func OpenReplicated(filename string, files identitytls.Files) (*Replicated, error) {
	file, err := os.Open(filename)
	if err != nil {
		return nil, errors.New("journal replicas configuration unavailable")
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > 64<<10 {
		return nil, errors.New("journal replicas configuration must be a bounded regular file")
	}
	decoder := json.NewDecoder(io.LimitReader(file, 64<<10))
	decoder.DisallowUnknownFields()
	var configuration ReplicatedConfig
	if decoder.Decode(&configuration) != nil {
		return nil, errors.New("invalid journal replicas configuration")
	}
	var trailing any
	if decoder.Decode(&trailing) != io.EOF {
		return nil, errors.New("trailing journal replicas configuration")
	}
	return newReplicated(configuration, files)
}

func newReplicated(configuration ReplicatedConfig, files identitytls.Files) (*Replicated, error) {
	if len(configuration.Replicas) != 2 {
		return nil, errors.New("two journal replicas required")
	}
	first, second := configuration.Replicas[0], configuration.Replicas[1]
	if first.Region == "" || second.Region == "" || first.Region == second.Region ||
		first.Identity == "" || second.Identity == "" || first.Identity == second.Identity {
		return nil, errors.New("journal replicas require distinct regions and workload identities")
	}
	result := &Replicated{}
	for index, configuration := range configuration.Replicas {
		if configuration.Identity != "journal-replica-"+configuration.Region ||
			!regionName.MatchString(configuration.Region) {
			return nil, errors.New("journal replica region or identity is invalid")
		}
		endpoint, err := identitytls.ParseEndpoint(configuration.Endpoint)
		if err != nil {
			return nil, err
		}
		configuration.Endpoint = strings.TrimSuffix(endpoint.String(), "/")
		tls, err := identitytls.Client(files, configuration.Identity)
		if err != nil {
			return nil, err
		}
		client := servicehttp.ClientWithHeaderTimeout(tls, replicaRequestTimeout)
		client.Timeout = replicaRequestTimeout
		result.replicas[index] = remoteReplica{configuration: configuration, client: client}
	}
	if result.replicas[0].configuration.Endpoint == result.replicas[1].configuration.Endpoint {
		return nil, errors.New("journal replicas must have distinct origins")
	}
	return result, nil
}

func (p remoteReplica) request(ctx context.Context, method, path string, body []byte, limit int64, status int) ([]byte, error) {
	request, err := http.NewRequestWithContext(ctx, method, p.configuration.Endpoint+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := p.client.Do(request)
	if err != nil {
		var timeout net.Error
		if errors.As(err, &timeout) && timeout.Timeout() {
			return nil, errReplicaTimeout
		}
		return nil, ErrUnavailable
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusServiceUnavailable && response.Header.Get("Retry-After") == "1" {
		return nil, ErrSnapshotStale
	}
	if response.StatusCode == http.StatusBadRequest {
		return nil, ErrCursor
	}
	if response.StatusCode == http.StatusNotFound {
		return nil, ErrNotFound
	}
	if response.StatusCode == http.StatusConflict {
		return nil, ErrConflict
	}
	if response.StatusCode != status {
		return nil, ErrUnavailable
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil || int64(len(raw)) > limit {
		return nil, ErrUnavailable
	}
	return raw, nil
}

func (p remoteReplica) append(ctx context.Context, event Envelope, raw []byte) (Receipt, error) {
	body, err := p.request(ctx, http.MethodPut, "/replica/v1/events/"+event.ID, raw, 4096, http.StatusOK)
	if err != nil {
		return Receipt{}, err
	}
	var response struct {
		Receipt
		Digest string `json:"digest"`
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&response) != nil || response.ID != event.ID ||
		response.Reference != wire.HexHash(raw) || response.Digest != wire.HexHash(raw) {
		return Receipt{}, ErrCorrupt
	}
	var trailing any
	if decoder.Decode(&trailing) != io.EOF {
		return Receipt{}, ErrCorrupt
	}

	return response.Receipt, nil
}

func (p remoteReplica) read(ctx context.Context, path string, limit int64) ([]byte, error) {
	if strings.HasPrefix(path, "/replica/v1/events/") {
		id := strings.TrimPrefix(path, "/replica/v1/events/")
		parsed, err := uuid.Parse(id)
		if err != nil || parsed == uuid.Nil || parsed.String() != id {
			return nil, ErrNotFound
		}
	}
	return p.request(ctx, http.MethodGet, path, nil, limit, http.StatusOK)
}

func (p remoteReplica) ready(ctx context.Context) error {
	_, err := p.request(ctx, http.MethodGet, "/replica/v1/ready", nil, 0, http.StatusNoContent)
	return err
}
