package store

import (
	"container/list"
	"time"
)

type kind uint8

const (
	kindString kind = iota
	kindHash
	kindList
	kindSet
	kindZSet
)

type value struct {
	kind      kind
	expiresAt time.Time

	str  []byte
	hash map[string][]byte
	list *list.List
	set  map[string]struct{}
	zset *zset
}

func (v value) hasExpiration() bool {
	return !v.expiresAt.IsZero()
}

func (v value) expired(now time.Time) bool {
	return v.hasExpiration() && !now.Before(v.expiresAt)
}
