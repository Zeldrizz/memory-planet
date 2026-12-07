// Package codec runs untrusted parsers in an empty, networkless Linux namespace.
package codec

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"memoryplanet/platform/parsersandbox"
)

type Sandbox struct {
	VipsRoot    string
	MaxPixels   int64
	MaxDuration time.Duration
}

func (s Sandbox) run(ctx context.Context, input, output, binary string, args ...string) ([]byte, error) {
	runner := parsersandbox.Runner{MaxDuration: s.MaxDuration}
	if s.VipsRoot != "" {
		root, err := filepath.Abs(s.VipsRoot)
		if err != nil {
			return nil, fmt.Errorf("vips root: %w", err)
		}
		runner.ReadOnly = []parsersandbox.Bind{{Source: root, Target: "/opt/vips"}}
		runner.Environment = map[string]string{
			"LD_LIBRARY_PATH": "/opt/vips/usr/lib/x86_64-linux-gnu",
			"VIPSHOME":        "/opt/vips/usr/lib",
		}
		if binary == "vipsheader" || binary == "vipsthumbnail" || binary == "vips" {
			binary = "/opt/vips/usr/bin/" + binary
		}
	}
	return runner.Run(ctx, input, output, binary, args...)
}

func (s Sandbox) Check(ctx context.Context, scratch string) error {
	if e := os.MkdirAll(scratch, 0700); e != nil {
		return e
	}
	dir, e := os.MkdirTemp(scratch, "sandbox-check-")
	if e != nil {
		return e
	}
	defer os.RemoveAll(dir)
	_, e = s.run(
		ctx,
		"",
		dir,
		"/usr/bin/sh",
		"-ec",
		`test -z "${DATABASE_URL-}"; test -z "${S3_SECRET_KEY-}"; `+
			`test -z "${MP_DATABASE_URL-}"; test -z "${MP_S3_SECRET_KEY-}"; `+
			`test ! -e /home; test ! -e /proc/self; test ! -e /proc/1; `+
			`test ! -e /etc/shadow; test ! -e /sys/class/net`,
	)
	if e != nil {
		return e
	}
	if _, e = s.run(ctx, "", dir, "ffmpeg", "-version"); e != nil {
		return e
	}
	_, e = s.run(ctx, "", dir, "vips", "--version")
	return e
}
