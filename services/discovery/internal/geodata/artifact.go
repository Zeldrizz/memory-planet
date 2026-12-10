package geodata

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"time"
)

const MaxArchiveBytes int64 = 32 << 20

var archiveSHA = regexp.MustCompile(`^[0-9a-f]{64}$`)

// VerifyArchive rejects an unpinned, truncated or unexpectedly shaped artifact.
// Row validation and the minimum city count remain part of the SQL transaction.
func VerifyArchive(ctx context.Context, path, expected string) error {
	if !archiveSHA.MatchString(expected) {
		return errors.New("city archive SHA256 required")
	}
	input, err := os.Open(path)
	if err != nil {
		return errors.New("city archive unavailable")
	}
	defer input.Close()
	info, err := input.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > MaxArchiveBytes {
		return errors.New("invalid city archive size or file type")
	}
	digest := sha256.New()
	buffer := make([]byte, 64<<10)
	limited := io.LimitReader(input, MaxArchiveBytes+1)
	var consumed int64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		count, err := limited.Read(buffer)
		consumed += int64(count)
		if consumed > MaxArchiveBytes {
			return errors.New("city archive too large")
		}
		_, _ = digest.Write(buffer[:count])
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return errors.New("city archive read failed")
		}
	}
	if hex.EncodeToString(digest.Sum(nil)) != expected {
		return errors.New("city archive checksum mismatch")
	}
	archive, err := zip.NewReader(input, info.Size())
	if err != nil || len(archive.File) != 1 || archive.File[0].Name != "cities500.txt" || archive.File[0].UncompressedSize64 > 128<<20 {
		return errors.New("invalid city archive layout")
	}
	return nil
}

func artifactURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return errors.New("city archive URL must use HTTPS without credentials")
	}
	return nil
}

// Fetch downloads a public, checksum-pinned artifact into an atomic local file.
// It runs only in the preparation Job; runtime pods never download a catalogue.
func Fetch(ctx context.Context, source, expected, destination string) error {
	client := artifactClient(nil)
	defer client.CloseIdleConnections()
	return fetch(ctx, client, source, expected, destination)
}

func artifactClient(roots *x509.CertPool) *http.Client {
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots},
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 15 * time.Second,
		IdleConnTimeout:       30 * time.Second,
		MaxConnsPerHost:       2,
		ForceAttemptHTTP2:     true,
		DisableCompression:    true,
	}
	return &http.Client{Transport: transport, CheckRedirect: func(request *http.Request, via []*http.Request) error {
		if len(via) >= 3 {
			return errors.New("too many city archive redirects")
		}
		return artifactURL(request.URL.String())
	}}
}

func fetch(ctx context.Context, client *http.Client, source, expected, destination string) error {
	if err := artifactURL(source); err != nil {
		return err
	}
	if !archiveSHA.MatchString(expected) {
		return errors.New("city archive SHA256 required")
	}
	if !filepath.IsAbs(destination) {
		return errors.New("city archive destination must be absolute")
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, source, nil)
	if err != nil {
		return errors.New("invalid city archive request")
	}
	request.Header.Set("Accept-Encoding", "identity")
	response, err := client.Do(request)
	if err != nil {
		return errors.New("city archive download unavailable")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK || response.ContentLength > MaxArchiveBytes {
		return errors.New("city archive download rejected")
	}
	temporary, err := os.CreateTemp(filepath.Dir(destination), ".cities-*.zip")
	if err != nil {
		return errors.New("city archive work directory unavailable")
	}
	defer os.Remove(temporary.Name())
	_, copyErr := io.Copy(temporary, io.LimitReader(response.Body, MaxArchiveBytes+1))
	syncErr := temporary.Sync()
	closeErr := temporary.Close()
	if copyErr != nil || syncErr != nil || closeErr != nil {
		return errors.New("city archive download incomplete")
	}
	if err := VerifyArchive(ctx, temporary.Name(), expected); err != nil {
		return err
	}
	if err := os.Chmod(temporary.Name(), 0644); err != nil {
		return err
	}
	if err := os.Rename(temporary.Name(), destination); err != nil {
		return errors.New("city archive publication failed")
	}
	return nil
}
