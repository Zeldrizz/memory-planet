// Package privacysink implements authenticated delivery of immutable encrypted
// records. It has no domain policy and no access to a service database.
package privacysink

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/securetoken"
)

var ErrReceipt = errors.New("privacy journal receipt mismatch")
var ErrUnavailable = errors.New("privacy journal unavailable")

type Client struct {
	HTTP     *http.Client
	Endpoint string
}

func Encrypt(keys securetoken.Keyring, intent wire.Intent) (wire.Envelope, error) {
	envelope := wire.Envelope{ID: intent.ID, KeyID: keys.Current, Producer: intent.Producer, SchemaVersion: 2}
	body, err := json.Marshal(intent)
	if err != nil {
		return envelope, err
	}
	envelope.Digest = wire.HexHash(body)
	envelope.Ciphertext, err = keys.Seal(body, envelope.EncryptionPurpose())
	if err != nil {
		return envelope, err
	}
	return envelope, envelope.Validate()
}

func Decrypt(keys securetoken.Keyring, envelope wire.Envelope) (wire.Intent, error) {
	var intent wire.Intent
	if err := envelope.Validate(); err != nil {
		return intent, err
	}
	body, err := keys.Open(envelope.KeyID, envelope.Ciphertext, envelope.EncryptionPurpose())
	if err != nil || wire.HexHash(body) != envelope.Digest {
		return intent, ErrReceipt
	}
	if json.Unmarshal(body, &intent) != nil || intent.ID != envelope.ID {
		return intent, ErrReceipt
	}
	if envelope.SchemaVersion == 2 && intent.Producer != envelope.Producer {
		return intent, ErrReceipt
	}
	return intent, nil
}

// Append repeats the exact persisted envelope. Never re-encrypt on retry: a
// random nonce would produce a different receipt for the same immutable ID.
func (c Client) Append(ctx context.Context, raw []byte) (wire.Receipt, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var envelope wire.Envelope
	if json.Unmarshal(raw, &envelope) != nil || envelope.Validate() != nil || envelope.SchemaVersion != 2 {
		return wire.Receipt{}, ErrReceipt
	}
	canonical, err := envelope.Encode()
	if err != nil || !bytes.Equal(canonical, raw) {
		return wire.Receipt{}, ErrReceipt
	}
	if _, err = identitytls.ParseEndpoint(c.Endpoint); err != nil {
		return wire.Receipt{}, err
	}
	request, err := http.NewRequestWithContext(
		ctx,
		http.MethodPut,
		c.Endpoint+"/internal/v1/events/"+envelope.ID,
		bytes.NewReader(raw),
	)
	if err != nil {
		return wire.Receipt{}, err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := c.HTTP.Do(request)
	if err != nil {
		return wire.Receipt{}, ErrUnavailable
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		return wire.Receipt{}, ErrUnavailable
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, 4097))
	var receipt wire.Receipt
	if err != nil || len(body) > 4096 || json.Unmarshal(body, &receipt) != nil ||
		receipt.ID != envelope.ID || receipt.Reference != wire.HexHash(raw) {
		return wire.Receipt{}, ErrReceipt
	}
	return receipt, nil
}
