package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	bolt "go.etcd.io/bbolt"
)

const (
	bucketInbox  = "inbox"
	bucketSeen   = "seen"
	bucketChats  = "chats"
	bucketSends  = "sends"
	bucketCards  = "cards"
	bucketClicks = "clicks"
	maxInbox     = 4096
	maxClicks    = 1024
)

var (
	errQueueFull    = errors.New("持久队列已满")
	errInboundWrite = errors.New("暂时无法持久保存飞书消息")
)

type store struct{ db *bolt.DB }

func openStore(dir string) (*store, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	db, err := bolt.Open(filepath.Join(dir, "state.db"), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	err = db.Update(func(tx *bolt.Tx) error {
		for _, name := range []string{bucketInbox, bucketSeen, bucketChats, bucketSends, bucketCards, bucketClicks} {
			if _, err := tx.CreateBucketIfNotExists([]byte(name)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return &store{db}, nil
}

func readRecord[T any](tx *bolt.Tx, bucket, key string) (T, bool, error) {
	var value T
	raw := tx.Bucket([]byte(bucket)).Get([]byte(key))
	if raw == nil {
		return value, false, nil
	}
	err := json.Unmarshal(raw, &value)
	return value, true, err
}

func putRecord(tx *bolt.Tx, bucket, key string, value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return tx.Bucket([]byte(bucket)).Put([]byte(key), raw)
}

func getRecord[T any](s *store, bucket, key string) (value T, found bool, err error) {
	err = s.db.View(func(tx *bolt.Tx) error {
		var readErr error
		value, found, readErr = readRecord[T](tx, bucket, key)
		return readErr
	})
	return
}

func (s *store) put(bucket, key string, value any) error {
	return s.db.Update(func(tx *bolt.Tx) error { return putRecord(tx, bucket, key, value) })
}

type entry[T any] struct {
	key   string
	value T
}

func records[T any](s *store, bucket string) ([]entry[T], error) {
	var entries []entry[T]
	err := s.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte(bucket)).ForEach(func(key, raw []byte) error {
			var value T
			if err := json.Unmarshal(raw, &value); err != nil {
				return err
			}
			entries = append(entries, entry[T]{string(key), value})
			return nil
		})
	})
	return entries, err
}

func (s *store) remove(bucket, key string) error {
	return s.db.Update(func(tx *bolt.Tx) error { return tx.Bucket([]byte(bucket)).Delete([]byte(key)) })
}
