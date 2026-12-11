// Package blob describes the S3 subset used by uploads, workers and delivery.
package blob

import (
	"context"
	"io"
	"time"
)

type Part struct {
	Number int32  `json:"part_number"`
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
	ETag   string `json:"etag"`
}

type SignedPart struct {
	Number    int32             `json:"part_number"`
	URL       string            `json:"url"`
	Headers   map[string]string `json:"headers"`
	ExpiresAt time.Time         `json:"expires_at"`
}

type Info struct {
	Bytes int64
	ETag  string
	Mime  string
}

type Multipart struct {
	Key, ID   string
	Initiated time.Time
}

type ListedObject struct {
	Key        string
	Bytes      int64
	ModifiedAt time.Time
}

type ObjectPage struct {
	Items []ListedObject
	Next  string
}

type Store interface {
	Objects(context.Context, string) (ObjectPage, error)
	MultipartPage(context.Context, string) (MultipartPage, error)
	Multiparts(context.Context, string) ([]Multipart, error)
	ExactMultiparts(context.Context, string) ([]Multipart, error)
	CreateMultipart(context.Context, string, string) (string, error)
	PresignPart(context.Context, string, string, Part, time.Time) (SignedPart, error)
	ListParts(context.Context, string, string) ([]Part, error)
	Complete(context.Context, string, string, []Part) error
	Abort(context.Context, string, string) error
	Head(context.Context, string) (Info, error)
	Read(context.Context, string, string) (io.ReadCloser, Info, error)
	Put(context.Context, string, string, io.ReadSeeker, int64) error
	Delete(context.Context, string) error
}

type MultipartPage struct {
	Items []Multipart
	Next  string
}
