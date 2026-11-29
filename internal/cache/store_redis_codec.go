package cache

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"sync"

	"github.com/klauspost/compress/zstd"
	"github.com/redis/go-redis/v9"
)

const redisZstdMarker = "\x00RCZ1"
const maxRedisDecodedSize = 64 << 20

var redisZstdEncoder = sync.OnceValues(func() (*zstd.Encoder, error) {
	return zstd.NewWriter(nil, zstd.WithEncoderConcurrency(4), zstd.WithEncoderLevel(zstd.SpeedFastest))
})

var redisZstdDecoder = sync.OnceValues(func() (*zstd.Decoder, error) {
	return zstd.NewReader(nil, zstd.WithDecoderConcurrency(4), zstd.WithDecoderMaxMemory(maxRedisDecodedSize),
		zstd.WithDecodeAllCapLimit(true))
})

var deleteCorruptRedisEntry = redis.NewScript(`
	if redis.call('GET', KEYS[1]) == ARGV[1] then
		return redis.call('DEL', KEYS[1])
	end
	return 0
`)

func compressRedisEntry(raw []byte) []byte {
	if compressed := encodeCacheZstd(raw); compressed != nil {
		return compressed
	}
	return raw
}

func encodeCacheZstd(raw []byte) []byte {
	if len(raw) < 256 || len(raw) > maxRedisDecodedSize {
		return nil
	}
	encoder, err := redisZstdEncoder()
	if err != nil {
		return nil
	}
	header := binary.LittleEndian.AppendUint32([]byte(redisZstdMarker), uint32(len(raw)))
	compressed := encoder.EncodeAll(raw, header)
	if len(compressed) >= len(raw) {
		return nil
	}
	return compressed
}

func decodeRedisEntry(raw []byte, entry *storedEntry) error {
	if bytes.HasPrefix(raw, []byte(redisZstdMarker)) {
		var err error
		raw, err = decodeCacheZstd(raw)
		if err != nil {
			return err
		}
	}
	return json.Unmarshal(raw, entry)
}

func decodeCacheZstd(data []byte) ([]byte, error) {
	frame, marked := bytes.CutPrefix(data, []byte(redisZstdMarker))
	if !marked || len(frame) < 4 {
		return nil, errors.New("incomplete compressed cache entry")
	}
	size := binary.LittleEndian.Uint32(frame)
	if size == 0 || size > maxRedisDecodedSize {
		return nil, errors.New("compressed cache entry exceeds the decode limit")
	}
	decoder, err := redisZstdDecoder()
	if err != nil {
		return nil, err
	}
	raw, err := decoder.DecodeAll(frame[4:], make([]byte, 0, int(size)))
	if err != nil {
		return nil, err
	}
	if len(raw) != int(size) {
		return nil, errors.New("compressed cache entry size mismatch")
	}
	return raw, nil
}
