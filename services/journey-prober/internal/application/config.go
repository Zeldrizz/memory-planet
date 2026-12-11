package application

import (
	"bytes"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"strconv"

	"memoryplanet/journey-prober/internal/archive"
	"memoryplanet/journey-prober/internal/publicapi"
	"memoryplanet/journey-prober/internal/scenario"
)

var ErrConfig = errors.New("invalid journey configuration or prepared fixture")

type Config struct {
	Backup        *archive.Config       `json:"backup,omitempty"`
	Version       int                   `json:"version"`
	Origin        string                `json:"origin"`
	ObjectOrigins []string              `json:"object_origins"`
	Owner         publicapi.Credentials `json:"owner"`
	Reader        publicapi.Credentials `json:"reader"`
	Listen        string                `json:"listen"`
	CAFile        string                `json:"ca_file,omitempty"`
}

type Fixture = scenario.Fixture

func Load(configPath, fixturePath string) (Config, Fixture, error) {
	c, err := LoadConfig(configPath)
	if err != nil {
		return c, Fixture{}, err
	}
	f, err := LoadFixture(fixturePath)
	return c, f, err
}

func LoadConfig(path string) (Config, error) {
	var c Config
	if readJSON(path, 64<<10, true, &c) != nil {
		return c, ErrConfig
	}
	host, port, err := net.SplitHostPort(c.Listen)
	number, e := strconv.ParseUint(port, 10, 16)
	if c.Version != 1 || err != nil || e != nil || net.ParseIP(host) == nil || number == 0 && !net.ParseIP(host).IsLoopback() || len(c.ObjectOrigins) == 0 {
		return c, ErrConfig
	}
	return c, nil
}

func LoadFixture(path string) (Fixture, error) {
	var f Fixture
	if readJSON(path, 256<<10, false, &f) != nil || f.Validate() != nil {
		return f, ErrConfig
	}
	return f, nil
}

func Clients(c Config) (*publicapi.Client, *publicapi.Client, error) {
	roots, err := roots(c.CAFile)
	if err != nil {
		return nil, nil, err
	}
	makeClient := func(credentials publicapi.Credentials) (*publicapi.Client, error) {
		return publicapi.New(publicapi.Options{Origin: c.Origin, ObjectOrigins: c.ObjectOrigins, Roots: roots, Credentials: credentials})
	}
	owner, err := makeClient(c.Owner)
	if err != nil {
		return nil, nil, err
	}
	reader, err := makeClient(c.Reader)
	if err != nil {
		owner.Close()
		return nil, nil, err
	}
	if owner.UserID() == reader.UserID() {
		owner.Close()
		reader.Close()
		return nil, nil, ErrConfig
	}
	return owner, reader, nil
}

func readJSON(path string, limit int64, secret bool, destination any) error {
	file, err := os.Open(path)
	if err != nil {
		return ErrConfig
	}
	defer file.Close()
	info, err := file.Stat()
	// Projected Kubernetes Secret files may be group-readable via fsGroup, but
	// never writable by that group or accessible by other users.
	if err != nil || !info.Mode().IsRegular() || info.Size() > limit || secret && info.Mode().Perm()&0137 != 0 {
		return ErrConfig
	}
	raw, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil || int64(len(raw)) > limit {
		return ErrConfig
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(destination) != nil || decoder.Decode(new(any)) != io.EOF {
		return ErrConfig
	}
	return nil
}

func roots(path string) (*x509.CertPool, error) {
	if path == "" {
		return nil, nil
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, ErrConfig
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > 1<<20 {
		return nil, ErrConfig
	}
	raw, err := io.ReadAll(io.LimitReader(file, (1<<20)+1))
	if err != nil || len(raw) > 1<<20 {
		return nil, ErrConfig
	}
	pool, err := x509.SystemCertPool()
	if err != nil {
		pool = x509.NewCertPool()
	}
	if !pool.AppendCertsFromPEM(raw) {
		return nil, ErrConfig
	}
	return pool, nil
}
