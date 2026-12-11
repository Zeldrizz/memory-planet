package config

import (
	"errors"
	"net/netip"
	"net/url"
	"os"
	"strconv"

	"memoryplanet/media/internal/s3store"
)

// LoadObjectStorage is also used by the one-shot CORS command. That command
// receives only bucket-policy credentials, never SQL or encryption keys.
func LoadObjectStorage() (s3store.Config, error) {
	c := s3store.Config{
		S3Region: os.Getenv("MP_S3_REGION"), S3Endpoint: os.Getenv("MP_S3_ENDPOINT"),
		S3PublicEndpoint: os.Getenv("MP_S3_PUBLIC_ENDPOINT"), S3Bucket: os.Getenv("MP_S3_BUCKET"),
		S3AccessKey: os.Getenv("MP_S3_ACCESS_KEY"), S3SecretKey: os.Getenv("MP_S3_SECRET_KEY"),
	}
	if value := os.Getenv("MP_S3_BUCKET_SLOTS"); value != "" {
		slots, err := strconv.Atoi(value)
		if err != nil || (slots != 1 && slots != 8) || (slots > 1 && len(c.S3Bucket) > 60) {
			return c, errors.New("media S3 bucket layout must use one or eight slots")
		}
		c.S3BucketSlots = slots
	}
	if c.S3AccessKey == "" || c.S3SecretKey == "" || c.S3Bucket == "" || c.S3Region == "" {
		return c, errors.New("media object storage configuration incomplete")
	}
	for _, raw := range []string{c.S3Endpoint, c.S3PublicEndpoint} {
		u, err := url.Parse(raw)
		if err != nil || u.Hostname() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
			return c, errors.New("media object storage endpoint must be an HTTPS origin")
		}
		if u.Scheme == "https" {
			continue
		}
		ip, err := netip.ParseAddr(u.Hostname())
		if u.Scheme != "http" || (u.Hostname() != "localhost" && (err != nil || !ip.IsLoopback())) {
			return c, errors.New("cleartext object storage is limited to loopback development")
		}
	}
	return c, nil
}
