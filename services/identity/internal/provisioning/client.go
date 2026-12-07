package provisioning

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	wire "memoryplanet/contracts/identity"
	"memoryplanet/platform/identitytls"
)

type HTTPParticipant struct {
	Client   *http.Client
	Endpoint string
}

func (p HTTPParticipant) Provision(ctx context.Context, command wire.ProvisionCommand) error {
	if _, err := identitytls.ParseEndpoint(p.Endpoint); err != nil {
		return err
	}
	body, err := json.Marshal(command)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(
		ctx,
		http.MethodPut,
		strings.TrimSuffix(p.Endpoint, "/")+"/internal/v1/accounts/"+command.OwnerID+"/provision",
		bytes.NewReader(body),
	)
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := p.Client.Do(request)
	if err != nil {
		return errors.New("provisioning transport unavailable")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		return errors.New("provisioning command not acknowledged")
	}
	return nil
}
