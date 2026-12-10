package recoveryset

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
)

// Decode rejects unknown fields, duplicate object keys and trailing values.
// Evidence files remain bounded even when the input is a pipe.
func Decode(input io.Reader, target any) error {
	raw, err := io.ReadAll(io.LimitReader(input, MaxBytes+1))
	if err != nil || len(raw) == 0 || len(raw) > MaxBytes {
		return ErrManifest
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err = uniqueValue(decoder, 0); err != nil {
		return ErrManifest
	}
	if _, err = decoder.Token(); err != io.EOF {
		return ErrManifest
	}
	decoder = json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(target) != nil {
		return ErrManifest
	}
	return nil
}

func uniqueValue(d *json.Decoder, depth int) error {
	if depth > 32 {
		return ErrManifest
	}
	token, err := d.Token()
	if err != nil {
		return err
	}
	delim, compound := token.(json.Delim)
	if !compound {
		return nil
	}
	switch delim {
	case '{':
		seen := map[string]bool{}
		for d.More() {
			token, err = d.Token()
			if err != nil {
				return err
			}
			key, ok := token.(string)
			if !ok || seen[key] {
				return ErrManifest
			}
			seen[key] = true
			if err = uniqueValue(d, depth+1); err != nil {
				return err
			}
		}
		token, err = d.Token()
		if err != nil || token != json.Delim('}') {
			return ErrManifest
		}
	case '[':
		for d.More() {
			if err = uniqueValue(d, depth+1); err != nil {
				return err
			}
		}
		token, err = d.Token()
		if err != nil || token != json.Delim(']') {
			return ErrManifest
		}
	default:
		return ErrManifest
	}
	return nil
}

// ReadPrivate refuses symlinks, shared permissions and non-regular inputs.
func ReadPrivate(path string) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > MaxBytes {
		return nil, errors.New("private regular input file required")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil || !os.SameFile(info, opened) {
		return nil, ErrManifest
	}
	raw, err := io.ReadAll(io.LimitReader(f, MaxBytes+1))
	if err != nil || len(raw) > MaxBytes {
		return nil, ErrManifest
	}
	return raw, nil
}

// Publish uses a private temporary file and an atomic no-clobber hard link.
// Existing recovery sets are never overwritten, even by a concurrent signer.
func Publish(path string, value any) error {
	if !filepath.IsAbs(path) {
		return errors.New("absolute output path required")
	}
	parent := filepath.Dir(path)
	info, err := os.Lstat(parent)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return errors.New("private output directory required")
	}
	file, err := os.CreateTemp(parent, ".recovery-set-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	raw, err := json.MarshalIndent(value, "", "  ")
	if err == nil && len(raw) > MaxBytes {
		err = ErrManifest
	}
	if err == nil {
		_, err = file.Write(append(raw, '\n'))
	}
	if err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Link(file.Name(), path); err != nil {
		return errors.New("recovery set output exists or cannot be published")
	}
	directory, err := os.Open(parent)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}
