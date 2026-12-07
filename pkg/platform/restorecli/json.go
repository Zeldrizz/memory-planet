package restorecli

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
)

// DecodeCommand bounds offline operator input and rejects unrecognized fields
// and trailing JSON rather than silently changing the requested restore step.
func DecodeCommand(input io.Reader, out any) error {
	raw, err := io.ReadAll(io.LimitReader(input, (1<<20)+1))
	if err != nil {
		return err
	}
	if len(raw) > 1<<20 {
		return errors.New("restore command exceeds limit")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(out); err != nil {
		return err
	}
	var extra any
	if decoder.Decode(&extra) != io.EOF {
		return errors.New("trailing restore command")
	}
	return nil
}
