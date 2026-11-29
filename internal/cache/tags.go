package cache

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hash"
	"slices"
	"time"

	"maas-smart-gateway/internal/cache/tagutil"
)

// TagOptions bounds the work and storage attributable to one tag.
type TagOptions struct {
	Enabled       bool
	MaxTags       int
	MaxTagLength  int
	MaxKeysPerTag int
}

func (o TagOptions) defaults() TagOptions {
	if o.MaxTags == 0 {
		o.MaxTags = 16
	}
	if o.MaxTagLength == 0 {
		o.MaxTagLength = 128
	}
	if o.MaxKeysPerTag == 0 {
		o.MaxKeysPerTag = 100000
	}
	return o
}

var (
	errTagStale    = errors.New("cache tag generation changed")
	errTagCapacity = errors.New("cache tag index capacity reached")
)

func (o *Orchestrator) TagsEnabled() bool {
	return o != nil && o.tags != nil
}

// NormalizeTags returns a canonical, case-sensitive set.
func (o *Orchestrator) NormalizeTags(raw []string) ([]string, error) {
	return tagutil.Normalize(raw, o.tags.opts.MaxTags, o.tags.opts.MaxTagLength)
}

type tagSet struct {
	Scope string   `json:"scope"`
	Names []string `json:"tags"`
}

func (s tagSet) intersects(other tagSet) bool {
	if s.Scope == "" || s.Scope != other.Scope {
		return false
	}
	for _, tag := range s.Names {
		if slices.Contains(other.Names, tag) {
			return true
		}
	}
	return false
}

// tagBinding is captured before dispatch and travels through deferred writes.
// The exact key, semantic fence and singleflight key all include its digest.
type tagBinding struct {
	tagSet
	versions [2][]string
	fence    string
}

func (b *tagBinding) set() tagSet {
	if b == nil {
		return tagSet{}
	}
	return b.tagSet
}

func (b *tagBinding) residentBytes() int64 {
	if b == nil {
		return 0
	}
	size := 112 + len(b.Scope) + len(b.fence)
	for _, name := range b.Names {
		size += 64 + len(name) // Tag string, inverted bucket and resident reference.
	}
	for _, versions := range b.versions {
		for _, version := range versions {
			size += 16 + len(version)
		}
	}
	return int64(size)
}

const tagFenceDimension = "routecache_document_tags"
const tagVersionTTL = 24 * time.Hour

func newTagVersion() string {
	var token [16]byte
	_, _ = rand.Read(token[:]) // Go's crypto/rand terminates if its source fails.
	return hex.EncodeToString(token[:])
}

func writeTagDigest(h hash.Hash, values ...string) {
	for _, value := range values {
		_, _ = h.Write([]byte(value))
		_, _ = h.Write([]byte{0})
	}
	_, _ = h.Write([]byte{0})
}

// BindTags enriches an input after tenant resolution. A dependency failure
// makes this request ineligible for caching on every layer.
func (o *Orchestrator) BindTags(ctx context.Context, in *KeyInput, normalized []string) error {
	if !o.TagsEnabled() || len(normalized) == 0 {
		return nil
	}
	binding := &tagBinding{tagSet: tagSet{Scope: semanticScope(in.TenantID), Names: normalized}}
	ctx, cancel := context.WithTimeout(ctx, 600*time.Millisecond)
	defer cancel()
	if err := o.tags.snapshot(ctx, binding); err != nil {
		return err
	}
	h := sha256.New()
	writeTagDigest(h, binding.Scope)
	writeTagDigest(h, normalized...)
	for _, versions := range binding.versions {
		writeTagDigest(h, versions...)
	}
	binding.fence = hex.EncodeToString(h.Sum(nil))
	in.tags = binding
	in.Extra = cloneStringMap(in.Extra)
	if in.Extra == nil {
		in.Extra = make(map[string]string, 1)
	}
	in.Extra[tagFenceDimension] = binding.fence
	return nil
}
