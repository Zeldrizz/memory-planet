package privacysink

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/google/uuid"

	wire "memoryplanet/contracts/privacy"
	"memoryplanet/platform/identitytls"
	"memoryplanet/platform/securetoken"
)

type Verified struct {
	Intent        wire.Intent     `json:"intent"`
	Receipt       wire.Receipt    `json:"receipt"`
	SchemaVersion int             `json:"schema_version"`
	RawEnvelope   json.RawMessage `json:"raw_envelope"`
}

func (c Client) read(ctx context.Context, path string, limit int64) ([]byte, error) {
	if c.HTTP == nil {
		return nil, ErrUnavailable
	}
	if _, err := identitytls.ParseEndpoint(c.Endpoint); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", c.Endpoint+path, nil)
	if err != nil {
		return nil, err
	}
	if request, ok := ctx.Value(manifestRequestKey{}).(string); ok {
		req.Header.Set(wire.ManifestRequestHeader, request)
	}
	response, err := c.HTTP.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, ErrUnavailable
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusServiceUnavailable && response.Header.Get("Retry-After") == "1" {
		return nil, ErrManifestPending
	}
	if response.StatusCode != 200 {
		return nil, ErrUnavailable
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil || int64(len(raw)) > limit {
		return nil, ErrUnavailable
	}
	return raw, nil
}

// ReadVerified requires the immutable receipt from a validated current journal
// manifest. Decryption alone does not prove that an event was acknowledged.
func (c Client) ReadVerified(
	ctx context.Context,
	receipt wire.Receipt,
	keys securetoken.Keyring,
) (Verified, error) {
	return c.readVerified(ctx, receipt, func(wire.Envelope) (securetoken.Keyring, error) { return keys, nil })
}

// ReadVerifiedByProducer keeps equal key IDs in independent owner keyrings
// separate. Historical legacy events use the explicit empty producer entry.
func (c Client) ReadVerifiedByProducer(
	ctx context.Context,
	receipt wire.Receipt,
	keyrings map[string]securetoken.Keyring,
) (Verified, error) {
	return c.readVerified(ctx, receipt, func(e wire.Envelope) (securetoken.Keyring, error) {
		keys, ok := keyrings[e.Producer]
		if !ok {
			return securetoken.Keyring{}, ErrReceipt
		}
		return keys, nil
	})
}

func (c Client) readVerified(
	ctx context.Context,
	receipt wire.Receipt,
	selectKeys func(wire.Envelope) (securetoken.Keyring, error),
) (Verified, error) {
	var out Verified
	id, err := uuid.Parse(receipt.ID)
	if err != nil || id == uuid.Nil || id.String() != receipt.ID || len(receipt.Reference) != 64 {
		return out, ErrReceipt
	}
	raw, err := c.read(ctx, "/internal/v1/events/"+receipt.ID, 2<<20)
	if err != nil {
		return out, err
	}
	if wire.HexHash(raw) != receipt.Reference {
		return out, ErrReceipt
	}
	var envelope wire.Envelope
	if json.Unmarshal(raw, &envelope) != nil || envelope.ID != receipt.ID {
		return out, ErrReceipt
	}
	keys, err := selectKeys(envelope)
	if err != nil {
		return out, err
	}
	intent, err := Decrypt(keys, envelope)
	if err != nil {
		return out, err
	}
	if err = intent.Validate(envelope.SchemaVersion); err != nil {
		return out, err
	}
	return Verified{
		Intent:        intent,
		Receipt:       receipt,
		SchemaVersion: envelope.SchemaVersion,
		RawEnvelope:   raw,
	}, nil
}
