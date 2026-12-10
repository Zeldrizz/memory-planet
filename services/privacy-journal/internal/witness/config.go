// Package witness keeps a separate, conditionally committed history of journal
// receipts. Its control objects are never restored from an application backup.
package witness

import (
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/url"
	"os"
	"regexp"

	"github.com/google/uuid"
)

type Config struct {
	Endpoint        string `json:"endpoint"`
	Region          string `json:"region"`
	Bucket          string `json:"bucket"`
	CredentialsFile string `json:"credentials_file"`
	CAFile          string `json:"ca_file,omitempty"`
	PathStyle       bool   `json:"path_style,omitempty"`
	Development     bool   `json:"development,omitempty"`
	LedgerID        string `json:"ledger_id"`
	Site            string `json:"site"`
	Epoch           uint64 `json:"epoch"`
	Partitions      int    `json:"partitions"`
}

type credentials struct {
	AccessKey string `json:"access_key"`
	SecretKey string `json:"secret_key"`
}

var bucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)
var siteName = regexp.MustCompile(`^[a-z][a-z0-9-]{0,46}$`)

func privateJSON(path string, value any) error {
	// Projected Kubernetes Secrets use symlinks and a read-only fsGroup. Check
	// the opened descriptor so atomic projection updates remain supported.
	file, err := os.Open(path)
	if err != nil {
		return errors.New("witness configuration unavailable")
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0137 != 0 || info.Size() > 64<<10 {
		return errors.New("private witness configuration required")
	}
	decoder := json.NewDecoder(io.LimitReader(file, (64<<10)+1))
	decoder.DisallowUnknownFields()
	if decoder.Decode(value) != nil {
		return errors.New("invalid witness configuration")
	}
	if decoder.Decode(new(any)) != io.EOF {
		return errors.New("trailing witness configuration")
	}
	return nil
}

func LoadConfig(path string) (Config, error) {
	var config Config
	if err := privateJSON(path, &config); err != nil {
		return config, err
	}
	return config, config.validate()
}

func (c Config) validate() error {
	id, err := uuid.Parse(c.LedgerID)
	if err != nil || id == uuid.Nil || id.String() != c.LedgerID || !siteName.MatchString(c.Site) || c.Epoch == 0 {
		return errors.New("invalid witness ledger identity")
	}
	if c.Partitions < 1 || c.Partitions > 256 || c.Partitions&(c.Partitions-1) != 0 {
		return errors.New("witness partitions must be a power of two in 1..256")
	}
	endpoint, err := url.Parse(c.Endpoint)
	if err != nil || endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" || (endpoint.Path != "" && endpoint.Path != "/") {
		return errors.New("invalid witness origin")
	}
	if endpoint.Scheme != "https" {
		ip := net.ParseIP(endpoint.Hostname())
		if !c.Development || endpoint.Scheme != "http" || ip == nil || !ip.IsLoopback() {
			return errors.New("witness requires verified HTTPS")
		}
	}
	if c.Region == "" || !bucketName.MatchString(c.Bucket) || c.CredentialsFile == "" {
		return errors.New("witness storage configuration incomplete")
	}
	return nil
}
