package s3store

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"memoryplanet/media/internal/storage"
)

func TestExactMultipartRepairUsesOneBoundedPageAndIgnoresPrefixNeighbors(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != "GET" || r.URL.Query().Get("prefix") != "old/key" || r.URL.Query().Get("max-uploads") != fmt.Sprint(storage.InventoryMultipartLimit) || !r.URL.Query().Has("uploads") {
			t.Error("unexpected multipart request", r.Method, r.URL.RawQuery)
		}
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, `<ListMultipartUploadsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>true</IsTruncated><NextKeyMarker>old/key/suffix</NextKeyMarker><NextUploadIdMarker>next</NextUploadIdMarker><Upload><Key>old/key</Key><UploadId>first</UploadId></Upload><Upload><Key>old/key/suffix</Key><UploadId>foreign</UploadId></Upload><Upload><Key>old/key</Key><UploadId>second</UploadId></Upload></ListMultipartUploadsResult>`)
	}))
	defer server.Close()
	store := New(Config{S3Region: "fixture", S3AccessKey: "fixture", S3SecretKey: "fixture", S3Endpoint: server.URL, S3PublicEndpoint: server.URL, S3Bucket: "fixture"})
	items, err := store.ExactMultiparts(t.Context(), "old/key")
	if err != nil || len(items) != 2 || calls.Load() != 1 {
		t.Fatal("unbounded or incomplete exact-key page", items, calls.Load(), err)
	}
	for _, item := range items {
		if item.Key != "old/key" || item.ID == "foreign" {
			t.Fatal("prefix neighbor selected", item)
		}
	}
}

func TestExactMultipartRepairRejectsProviderPageAboveTheRequestedBound(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, `<ListMultipartUploadsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`)
		for range storage.InventoryMultipartLimit + 1 {
			fmt.Fprint(w, `<Upload><Key>key</Key><UploadId>upload</UploadId></Upload>`)
		}
		fmt.Fprint(w, `</ListMultipartUploadsResult>`)
	}))
	defer server.Close()
	store := New(Config{S3Region: "fixture", S3AccessKey: "fixture", S3SecretKey: "fixture", S3Endpoint: server.URL, S3PublicEndpoint: server.URL, S3Bucket: "fixture"})
	if items, err := store.ExactMultiparts(t.Context(), "key"); err == nil || items != nil {
		t.Fatal("oversized page accepted", len(items), err)
	}
}
