package privacy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
)

// ReadManifestStream verifies newline-separated pages with bounded memory.
func ReadManifestStream(ctx context.Context, in io.Reader) (ManifestSummary, error) {
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 64<<10), 512<<10)
	var verifier ManifestVerifier
	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return ManifestSummary{}, err
		}
		decoder := json.NewDecoder(bytes.NewReader(scanner.Bytes()))
		decoder.DisallowUnknownFields()
		var page ManifestPage
		if decoder.Decode(&page) != nil {
			return ManifestSummary{}, ErrManifest
		}
		var trailing any
		if decoder.Decode(&trailing) != io.EOF {
			return ManifestSummary{}, ErrManifest
		}
		if err := verifier.Add(page); err != nil {
			return ManifestSummary{}, err
		}
	}
	if err := scanner.Err(); err != nil {
		return ManifestSummary{}, err
	}
	if err := ctx.Err(); err != nil {
		return ManifestSummary{}, err
	}
	return verifier.Summary()
}
