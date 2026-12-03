package engine

import (
	"bytes"
	"encoding/binary"
	"math/rand"

	"example.com/service-pilot/s04/internal/ticket"
)

// maxSkipLevel bounds the skip-list tower height. With at most a few hundred
// thousand physical entries a level of ~18 gives O(log n) seeks.
const maxSkipLevel = 18

// indexEntry is one physical, version-stamped index record for a ticket state
// inside one ordered scope ("" = unfiltered all-tickets scope, otherwise a
// status string).
//
// A state is visible at snapshot version V exactly when
//
//	Birth <= V && (Death == 0 || V < Death)
//
// where Birth is the commit version that introduced the state and Death is the
// commit version that superseded it (another update, a status move or a
// delete). Intervals for the same (scope, ticket id) are disjoint and
// contiguous, so each ticket contributes at most one visible row per snapshot.
type indexEntry struct {
	Scope  string
	Ord    []byte // total order key, see makeOrd
	Rank   uint64 // ticket.Rank(UpdatedAt): ascending Ord time prefix == list order
	ID     string
	Birth  int64
	Death  int64 // 0 means the state is still current
	Ticket ticket.Ticket
}

// makeOrd builds the total-order key:
//
//	rank(8 BE) | idLen(2 BE) | id bytes | birthVersion(8 BE)
//
// The length-prefixed id makes tuple comparison unambiguous (no prefix
// ambiguity). Lexicographic order of the first 10+len(id) bytes is the list
// order (updated_at DESC, id ASC); the trailing birth version only breaks
// ties between historical states of the same ticket that share a timestamp.
func makeOrd(updatedAtMilli int64, id string, birthVersion int64) []byte {
	ord := make([]byte, 8+2+len(id)+8)
	binary.BigEndian.PutUint64(ord[0:8], ticket.Rank(updatedAtMilli))
	binary.BigEndian.PutUint16(ord[8:10], uint16(len(id)))
	copy(ord[10:10+len(id)], id)
	binary.BigEndian.PutUint64(ord[10+len(id):], uint64(birthVersion))
	return ord
}

// logicalCmpBoundary compares an entry's logical list tuple against a cursor
// boundary (boundary timestamp + id). Returns -1/0/+1 in the same orientation
// as byte order of the logical prefix (newer timestamp first).
func logicalCmpBoundary(e *indexEntry, boundaryTS int64, boundaryID string) int {
	bRank := ticket.Rank(boundaryTS)
	if e.Rank < bRank {
		return -1
	}
	if e.Rank > bRank {
		return 1
	}
	if e.ID < boundaryID {
		return -1
	}
	if e.ID > boundaryID {
		return 1
	}
	return 0
}

type skipNode struct {
	key   []byte
	entry *indexEntry
	next  []*skipNode
}

// skipList is a deterministic-seeded in-memory ordered index. It is rebuilt
// from the local files on every open and after compaction; it never persists
// itself.
type skipList struct {
	head  *skipNode
	level int
	rng   *rand.Rand
	size  int64
}

func newSkipList(seed int64) *skipList {
	head := &skipNode{next: make([]*skipNode, maxSkipLevel)}
	return &skipList{
		head:  head,
		level: 1,
		rng:   rand.New(rand.NewSource(seed)),
	}
}

// insert adds a node. Keys are unique within a list: every physical entry has
// a distinct (rank, id, birthVersion) ord.
func (l *skipList) insert(key []byte, e *indexEntry) {
	updates := make([]*skipNode, maxSkipLevel)
	cur := l.head
	for i := l.level - 1; i >= 0; i-- {
		for cur.next[i] != nil && bytes.Compare(cur.next[i].key, key) < 0 {
			cur = cur.next[i]
		}
		updates[i] = cur
	}

	lvl := 1
	for lvl < maxSkipLevel && l.rng.Intn(2) == 0 {
		lvl++
	}
	if lvl > l.level {
		for i := l.level; i < lvl; i++ {
			updates[i] = l.head
		}
		l.level = lvl
	}

	n := &skipNode{key: key, entry: e, next: make([]*skipNode, lvl)}
	for i := 0; i < lvl; i++ {
		n.next[i] = updates[i].next[i]
		updates[i].next[i] = n
	}
	l.size++
}

// seekGE returns the first node whose key is >= key, or nil.
func (l *skipList) seekGE(key []byte) *skipNode {
	cur := l.head
	for i := l.level - 1; i >= 0; i-- {
		for cur.next[i] != nil && bytes.Compare(cur.next[i].key, key) < 0 {
			cur = cur.next[i]
		}
	}
	return cur.next[0]
}

// first returns the smallest node (the first entry in list order).
func (l *skipList) first() *skipNode { return l.head.next[0] }

// countEntries returns the number of physical nodes (for stats).
func (l *skipList) countEntries() int64 { return l.size }
