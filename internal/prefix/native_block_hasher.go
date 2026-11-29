package prefix

import (
	"bytes"
	"container/list"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

const maxNativeRequestBytes = 1 << 20
const nativeBlockCacheCapacity = 128

// NativeBlockHasher maps a text chat request to a versioned engine block chain.
type NativeBlockHasher interface {
	HashBlocks(engineModel string, body []byte) *NativeBlockChain
}

type NativeBlockChain struct {
	EngineModel string   `json:"engine_model"`
	Revision    string   `json:"revision"`
	Tokens      int      `json:"tokens"`
	BlockSize   int      `json:"block_size"`
	Hashes      []string `json:"block_hashes"`
}

func (c *NativeBlockChain) valid(engine string) bool {
	if c == nil || c.EngineModel != engine || c.Revision == "" || c.BlockSize <= 0 || c.BlockSize > 128 ||
		c.Tokens <= 0 || len(c.Hashes) > 8192 || c.Tokens/c.BlockSize != len(c.Hashes) {
		return false
	}
	for _, key := range c.Hashes {
		hash, ok := strings.CutPrefix(key, "native:")
		if !ok || len(hash) != 16 && len(hash) != 64 {
			return false
		}
		if _, err := hex.DecodeString(hash); err != nil || hash != strings.ToLower(hash) {
			return false
		}
	}
	return true
}

type httpNativeBlockHasher struct {
	url, token string
	client     *http.Client
	slots      chan struct{}
	mu         sync.Mutex
	cache      map[[32]byte]*list.Element
	recent     list.List
}

type nativeBlockCacheEntry struct {
	key   [32]byte
	chain *NativeBlockChain
}

// NewHTTPNativeBlockHasher takes the already validated loopback bridge URL.
// An empty address disables request-side hashing.
func NewHTTPNativeBlockHasher(url, token string) NativeBlockHasher {
	if url == "" {
		return nil
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	return &httpNativeBlockHasher{url: url, token: token, slots: make(chan struct{}, 16),
		cache: make(map[[32]byte]*list.Element),
		client: &http.Client{Transport: transport, Timeout: 100 * time.Millisecond,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}

func (h *httpNativeBlockHasher) HashBlocks(engine string, body []byte) *NativeBlockChain {
	if len(body) == 0 || len(body) > maxNativeRequestBytes {
		return nil
	}
	wire, err := json.Marshal(struct {
		Engine  string          `json:"engine_model"`
		Request json.RawMessage `json:"request"`
	}{engine, body})
	if err != nil || len(wire) > maxNativeRequestBytes {
		return nil
	}
	key := sha256.Sum256(wire)
	h.mu.Lock()
	if cached := h.cache[key]; cached != nil {
		h.recent.MoveToFront(cached)
		chain := cached.Value.(nativeBlockCacheEntry).chain
		h.mu.Unlock()
		return chain
	}
	h.mu.Unlock()
	select {
	case h.slots <- struct{}{}:
		defer func() { <-h.slots }()
	default:
		return nil
	}

	req, err := http.NewRequest(http.MethodPost, h.url, bytes.NewReader(wire))
	if err != nil {
		return nil
	}
	req.Header.Set("Content-Type", "application/json")
	if h.token != "" {
		req.Header.Set("Authorization", "Bearer "+h.token)
	}
	resp, err := h.client.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxNativeRequestBytes+1))
	var chain NativeBlockChain
	if err != nil || len(raw) > maxNativeRequestBytes || json.Unmarshal(raw, &chain) != nil || !chain.valid(engine) {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if cached := h.cache[key]; cached != nil {
		h.recent.MoveToFront(cached)
		return cached.Value.(nativeBlockCacheEntry).chain
	}
	if len(h.cache) == nativeBlockCacheCapacity {
		oldest := h.recent.Back()
		delete(h.cache, oldest.Value.(nativeBlockCacheEntry).key)
		h.recent.Remove(oldest)
	}
	h.cache[key] = h.recent.PushFront(nativeBlockCacheEntry{key: key, chain: &chain})
	return &chain
}
