package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	"memoryplanet/media/internal/replication"
	"memoryplanet/media/internal/s3store"
)

type Replication struct {
	Target  replication.Target
	Storage s3store.Config
	Timeout time.Duration
}

func replicaJSON(path string, value any) error {
	info, err := os.Lstat(path)
	if err != nil {
		return errors.New("replication configuration unavailable")
	}
	if info.Mode()&os.ModeSymlink != 0 {
		link, err := os.Readlink(path)
		if err != nil || link != filepath.Join("..data", filepath.Base(path)) {
			return errors.New("replication configuration symlink denied")
		}
	}
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer root.Close()
	file, err := root.Open(filepath.Base(path))
	if err != nil {
		return err
	}
	defer file.Close()
	info, err = file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0137 != 0 || info.Size() > 64<<10 {
		return errors.New("private replication configuration required")
	}
	raw, err := io.ReadAll(io.LimitReader(file, (64<<10)+1))
	if err != nil || len(raw) > 64<<10 {
		return errors.New("replication configuration unavailable")
	}
	scan := json.NewDecoder(bytes.NewReader(raw))
	if uniqueReplicaJSON(scan, 0) != nil {
		return errors.New("duplicate or invalid replication JSON")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(value) != nil {
		return errors.New("invalid replication configuration")
	}
	var extra any
	if decoder.Decode(&extra) != io.EOF {
		return errors.New("trailing replication configuration")
	}
	return nil
}

func LoadReplicationTarget(path string) (replication.Target, error) {
	var target replication.Target
	if err := replicaJSON(path, &target); err != nil {
		return target, err
	}
	if !target.Valid() {
		return target, replication.ErrChanged
	}
	return target, nil
}

func LoadReplication(path string, source s3store.Config, epoch string) (*Replication, error) {
	if path == "" {
		return nil, nil
	}
	var input struct {
		Target replication.Target `json:"target"`
		Store  struct {
			Endpoint string `json:"endpoint"`
			Region   string `json:"region"`
			Bucket   string `json:"bucket"`
			Access   string `json:"access_key"`
			Secret   string `json:"secret_key"`
		} `json:"store"`
		Timeout string `json:"copy_timeout"`
	}
	if err := replicaJSON(path, &input); err != nil {
		return nil, err
	}
	if !input.Target.Valid() || input.Target.Epoch != epoch || input.Target.SourceBucket != source.S3Bucket || input.Store.Bucket != input.Target.Bucket ||
		source.S3Region != "ru-6" || source.S3Endpoint != "https://s3.ru-6.storage.selcloud.ru" ||
		input.Store.Region != "ru-1" || input.Store.Endpoint != "https://s3.ru-1.storage.selcloud.ru" || input.Store.Access == "" || input.Store.Secret == "" || input.Store.Access == source.S3AccessKey {
		return nil, errors.New("independent ru-1 replication store required")
	}
	timeout, err := time.ParseDuration(input.Timeout)
	if err != nil || timeout < time.Minute || timeout > 24*time.Hour {
		return nil, errors.New("replication copy timeout must be between one minute and 24 hours")
	}
	return &Replication{Target: input.Target, Timeout: timeout, Storage: s3store.Config{S3Endpoint: input.Store.Endpoint, S3PublicEndpoint: input.Store.Endpoint, S3Region: input.Store.Region, S3Bucket: input.Store.Bucket, S3BucketSlots: source.S3BucketSlots, S3AccessKey: input.Store.Access, S3SecretKey: input.Store.Secret}}, nil
}

func uniqueReplicaJSON(d *json.Decoder, depth int) error {
	if depth > 16 {
		return errors.New("replication JSON too deep")
	}
	token, err := d.Token()
	if err != nil {
		return err
	}
	delim, compound := token.(json.Delim)
	if !compound {
		return nil
	}
	if delim == '{' {
		seen := map[string]bool{}
		for d.More() {
			key, err := d.Token()
			if err != nil {
				return err
			}
			name, ok := key.(string)
			if !ok || seen[name] {
				return errors.New("duplicate JSON field")
			}
			seen[name] = true
			if err = uniqueReplicaJSON(d, depth+1); err != nil {
				return err
			}
		}
		end, err := d.Token()
		if err != nil || end != json.Delim('}') {
			return errors.New("invalid JSON object")
		}
		return nil
	}
	if delim == '[' {
		for d.More() {
			if err = uniqueReplicaJSON(d, depth+1); err != nil {
				return err
			}
		}
		end, err := d.Token()
		if err != nil || end != json.Delim(']') {
			return errors.New("invalid JSON array")
		}
		return nil
	}
	return errors.New("invalid JSON value")
}
