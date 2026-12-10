// Package preparation explicitly creates a synthetic control dataset.
// Each mutating request is durable before effects and has one frozen command.
package preparation

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"regexp"
	"time"

	"github.com/google/uuid"
	bolt "go.etcd.io/bbolt"
	"memoryplanet/journey-prober/internal/publicapi"
)

var (
	ErrState   = errors.New("invalid preparation journal")
	ErrBinding = errors.New("preparation journal belongs to another configuration")
	ErrExpired = errors.New("expired unfinished preparation command requires reconciliation")
	ErrFixture = errors.New("prepared control data did not match expected identities or content")
)
var bucket = []byte("preparation-v1")
var stepName = regexp.MustCompile(`^[a-z0-9._-]{1,80}$`)

type journal struct {
	db        *bolt.DB
	namespace uuid.UUID
	now       func() time.Time
}

type command struct {
	Actor        string          `json:"actor"`
	Method       string          `json:"method"`
	Path         string          `json:"path"`
	Body         json.RawMessage `json:"body,omitempty"`
	ETag         string          `json:"etag"`
	Key          string          `json:"key"`
	Created      time.Time       `json:"created"`
	Response     json.RawMessage `json:"response,omitempty"`
	Status       int             `json:"status"`
	ResponseETag string          `json:"response_etag"`
}

func openJournal(path, binding string, namespace uuid.UUID) (*journal, error) {
	if info, err := os.Lstat(path); err == nil {
		if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
			return nil, ErrState
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: 100 * time.Millisecond})
	if err != nil {
		return nil, err
	}
	j := &journal{db: db, namespace: namespace, now: time.Now}
	err = db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		if b == nil {
			if key, _ := tx.Cursor().First(); key != nil {
				return ErrState
			}
			var err error
			b, err = tx.CreateBucket(bucket)
			if err != nil {
				return err
			}
			return b.Put([]byte("binding"), []byte(binding))
		}
		if !bytes.Equal(b.Get([]byte("binding")), []byte(binding)) {
			return ErrBinding
		}
		count := 0
		return b.ForEach(func(key, raw []byte) error {
			if string(key) == "binding" {
				return nil
			}
			count++
			if !stepName.Match(key) || count > 128 {
				return ErrState
			}
			_, err := decodeCommand(raw)
			return err
		})
	})
	if err != nil {
		db.Close()
		return nil, err
	}
	return j, nil
}

func decodeCommand(raw []byte) (command, error) {
	var c command
	if len(raw) == 0 || len(raw) > 256<<10 {
		return c, ErrState
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&c) != nil || decoder.Decode(new(any)) != io.EOF || !validID(c.Actor) || !validID(c.Key) ||
		c.Created.IsZero() || len(c.Body) > 8192 || len(c.Body) > 0 && !json.Valid(c.Body) || len(c.ETag) > 256 ||
		c.Method != "POST" && c.Method != "PUT" || len(c.Path) > 512 || len(c.Path) < 8 || c.Path[:8] != "/api/v1/" ||
		len(c.Response) > 0 && (!json.Valid(c.Response) || c.Status < 200 || c.Status >= 300) {
		return c, ErrState
	}
	return c, nil
}

func (j *journal) do(ctx context.Context, client *publicapi.Client, name, method, path string, body any, etag string, want int, out any) error {
	if !stepName.MatchString(name) {
		return ErrState
	}
	var raw json.RawMessage
	if body != nil {
		var err error
		raw, err = json.Marshal(body)
		if err != nil {
			return ErrState
		}
	}
	proposed := command{Actor: client.UserID(), Method: method, Path: path, Body: raw, ETag: etag, Key: uuid.NewSHA1(j.namespace, []byte(name)).String(), Created: j.now().UTC()}
	saved := proposed
	err := j.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucket)
		if existing := b.Get([]byte(name)); existing != nil {
			var err error
			saved, err = decodeCommand(existing)
			if err != nil {
				return err
			}
			if saved.Actor != proposed.Actor || saved.Method != method || saved.Path != path || !bytes.Equal(saved.Body, raw) || saved.Key != proposed.Key {
				return ErrState
			}
			// The original If-Match stays frozen even if a fresh GET now sees the
			// version produced by this same command before its reply was lost.
			return nil
		}
		if b.Stats().KeyN >= 129 {
			return ErrState
		}
		encoded, err := json.Marshal(proposed)
		if err != nil {
			return err
		}
		if _, err = decodeCommand(encoded); err != nil {
			return err
		}
		return b.Put([]byte(name), encoded)
	})
	if err != nil {
		return err
	}
	if len(saved.Response) > 0 {
		if saved.Status != want || out != nil && json.Unmarshal(saved.Response, out) != nil {
			return ErrState
		}
		return nil
	}
	if !j.now().Before(saved.Created.Add(24 * time.Hour)) {
		return ErrExpired
	}
	var response json.RawMessage
	var input any
	if len(saved.Body) > 0 {
		input = saved.Body
	}
	meta, err := client.JSON(ctx, saved.Method, saved.Path, input, &response, publicapi.Call{Key: saved.Key, ETag: saved.ETag, Want: []int{want}})
	if err != nil {
		return err
	}
	saved.Response = response
	saved.Status = meta.Status
	saved.ResponseETag = meta.ETag
	if len(response) == 0 {
		return ErrState
	}
	encoded, err := json.Marshal(saved)
	if err != nil {
		return err
	}
	if _, err = decodeCommand(encoded); err != nil {
		return err
	}
	if err = j.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(bucket).Put([]byte(name), encoded) }); err != nil {
		return err
	}
	if out != nil && json.Unmarshal(saved.Response, out) != nil {
		return ErrState
	}
	return nil
}

func validID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil && id.String() == s
}
