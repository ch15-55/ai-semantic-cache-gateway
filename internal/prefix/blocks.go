package prefix

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"math"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/cespare/xxhash/v2"
)

const maxPrefixBlocks = 256

type BlockChain struct {
	blocks       []prefixBlock
	total        int
	model        string
	engineModel  string
	engineBlocks []prefixBlock
	previousTurn string
	native       *NativeBlockChain
}

type prefixBlock struct {
	key   string
	runes int
}

// Blocks builds a chain using the directory's configured block size.
func (d *Directory) Blocks(normalized []byte, model string) BlockChain {
	if d == nil {
		return BlockChain{}
	}
	chain := BuildBlockChain(normalized, model, d.blockRunes)
	if d.kvEvents != nil && chain.total > 0 {
		engineModel := d.kvEvents.engineModel(model)
		if engineModel != "" && engineModel != model {
			chain.engineModel = engineModel
			chain.engineBlocks = BuildBlockChain(normalized, engineModel, d.blockRunes).blocks
		}
	}
	return chain
}

// RequestBlocks resolves the native chain once for the request. Observations
// use Blocks and do not contact the tokenizer.
func (d *Directory) RequestBlocks(normalized []byte, model string, body []byte) BlockChain {
	chain := d.Blocks(normalized, model)
	if d.kvEvents != nil && d.kvEvents.opts.NativeHasher != nil && chain.total > 0 {
		engine := chain.engineModel
		if engine == "" {
			engine = chain.model
		}
		chain.native = d.kvEvents.opts.NativeHasher.HashBlocks(engine, body)
	}
	return chain
}

// BuildBlockChain hashes normalized messages without splitting UTF-8 or
// concatenating across message boundaries. Hashes are namespaced by model.
func BuildBlockChain(normalized []byte, model string, blockRunes int) BlockChain {
	if blockRunes <= 0 || model == "" || !utf8.Valid(normalized) {
		return BlockChain{}
	}
	var messages []json.RawMessage
	if json.Unmarshal(normalized, &messages) != nil {
		return BlockChain{}
	}
	chain := BlockChain{model: model, blocks: make([]prefixBlock, 0, min(len(messages), maxPrefixBlocks))}
	prev := xxhash.Sum64String(model)
	h := xxhash.New()
	imageHash := sha256.New()
	var imageChain []byte
	var header [9]byte
	var saltLength [4]byte
	previousTurn := continuationBoundary(messages)
	for i, message := range messages {
		salt := prefixImageFingerprints(message)
		binary.LittleEndian.PutUint32(saltLength[:], uint32(len(salt)))
		if len(salt) > 0 && imageChain == nil {
			imageChain = make([]byte, 0, sha256.Size)
		}
		for len(message) > 0 {
			if len(chain.blocks) == maxPrefixBlocks {
				chain.total += utf8.RuneCount(message)
				break
			}
			end, count := 0, 0
			for end < len(message) && count < blockRunes {
				_, width := utf8.DecodeRune(message[end:])
				end += width
				count++
			}
			chain.total += count
			binary.LittleEndian.PutUint64(header[:8], prev)
			header[8] = 0
			if end == len(message) {
				header[8] = 1
			}
			var hash string
			if imageChain != nil {
				imageHash.Reset()
				_, _ = imageHash.Write(header[:])
				_, _ = imageHash.Write(imageChain)
				_, _ = imageHash.Write(saltLength[:])
				_, _ = imageHash.Write(salt)
				_, _ = imageHash.Write(message[:end])
				imageChain = imageHash.Sum(imageChain[:0])
				hash = hex.EncodeToString(imageChain)
			} else {
				h.Reset()
				_, _ = h.Write(header[:])
				_, _ = h.Write(message[:end])
				prev = h.Sum64()
				hash = strconv.FormatUint(prev, 16)
			}
			chain.blocks = append(chain.blocks, prefixBlock{"block:" + hash, chain.total})
			if i == previousTurn && end == len(message) {
				chain.previousTurn = "block:" + hash
			}
			message = message[end:]
		}
	}
	return chain
}

// Salt the first block of an image-bearing message with the full ordered
// fingerprints, even when the normal rune split would cut through a digest.
func prefixImageFingerprints(raw []byte) []byte {
	if !bytes.Contains(raw, []byte(`"image_url"`)) {
		return nil
	}
	var message struct {
		Content []struct {
			Type  string `json:"type"`
			Image struct {
				SHA256 string `json:"sha256"`
			} `json:"image_url"`
		} `json:"content"`
	}
	if json.Unmarshal(raw, &message) != nil {
		return nil
	}
	var fingerprints []byte
	for _, part := range message.Content {
		if part.Type == "image_url" && len(part.Image.SHA256) == 2*sha256.Size {
			fingerprints = append(fingerprints, part.Image.SHA256...)
		}
	}
	return fingerprints
}

// Keys returns the hashed blocks in prefix order.
func (c BlockChain) Keys() []string {
	keys := make([]string, len(c.blocks))
	for i, block := range c.blocks {
		keys[i] = block.key
	}
	return keys
}

func (d *Directory) BlockMode() bool { return d != nil && d.blockRunes > 0 }

func (d *Directory) ObserveBlocks(chain BlockChain, instanceID string) {
	for _, block := range chain.blocks {
		d.Observe(block.key, instanceID)
	}
}

// BlockWeight evaluates the longest surviving prefix with the most recent KV
// pressure snapshot. A missing block never implies its shorter entries exist.
func (d *Directory) BlockWeight(chain BlockChain, instanceID string, kvUsage float64) float64 {
	if chain.total == 0 || instanceID == "" {
		return 0
	}
	ttl := d.ttl
	if d.adaptiveTTL && !math.IsNaN(kvUsage) {
		kvUsage = max(0, min(1, kvUsage))
		ttl = time.Duration(float64(ttl) * max(0.25, 1-0.75*kvUsage))
	}
	now := time.Now()
	d.lookups.Add(1)
	if d.kvEvents != nil {
		if weight, confirmed := d.kvEvents.weight(chain, instanceID, now); confirmed {
			if weight > 0 {
				d.hits.Add(1)
			}
			return weight
		}
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	for i := len(chain.blocks) - 1; i >= 0; i-- {
		block := chain.blocks[i]
		at, ok := d.entries[block.key][instanceID]
		if !ok {
			continue
		}
		age := max(0, now.Sub(at))
		if age >= ttl {
			continue
		}
		d.hits.Add(1)
		return float64(block.runes) / float64(chain.total) * math.Exp(-float64(age)/float64(ttl))
	}
	return 0
}
