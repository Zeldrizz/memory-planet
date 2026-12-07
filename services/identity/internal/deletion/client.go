package deletion

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	wire "memoryplanet/contracts/identity"
	"net/http"
	"strconv"
	"time"
)

type HTTPParticipant struct {
	Client   *http.Client
	Endpoint string
}

func (p HTTPParticipant) Delete(ctx context.Context, command wire.DeleteCommand) (wire.DeleteReceipt, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var receipt wire.DeleteReceipt
	body, err := json.Marshal(command)
	if err != nil {
		return receipt, err
	}
	path := p.Endpoint + "/internal/v1/accounts/" + command.OwnerID + "/deletion-fences/" + strconv.FormatInt(
		command.Generation,
		10,
	)
	request, err := http.NewRequestWithContext(ctx, http.MethodPut, path, bytes.NewReader(body))
	if err != nil {
		return receipt, err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := p.Client.Do(request)
	if err != nil {
		return receipt, errors.New("deletion participant unavailable")
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		return receipt, errors.New("deletion participant rejected command")
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, 4097))
	if err != nil || len(raw) > 4096 || json.Unmarshal(raw, &receipt) != nil {
		return receipt, errors.New("invalid deletion receipt")
	}
	return receipt, nil
}
