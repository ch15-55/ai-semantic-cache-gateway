package cache

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"strings"
)

// normalizeImageURL replaces the image descriptor with a compact fingerprint.
// Valid base64 data URIs are identified by decoded bytes plus media metadata.
// Remote URLs are identified by reference and detail without fetching them.
func normalizeImageURL(raw json.RawMessage) json.RawMessage {
	var descriptor map[string]json.RawMessage
	if json.Unmarshal(raw, &descriptor) != nil || descriptor == nil {
		if url := toolText(raw); url != "" {
			descriptor = map[string]json.RawMessage{"url": raw}
		}
	}
	h := sha256.New()
	if descriptor == nil {
		_, _ = h.Write([]byte("raw\x00"))
		_, _ = h.Write(raw)
	} else {
		_, _ = h.Write([]byte("descriptor\x00"))
		url := toolText(descriptor["url"])
		if media, data, ok := decodeImageDataURL(url); ok {
			dataDigest := sha256.Sum256(data)
			descriptor["url"], _ = json.Marshal([2]string{media, hex.EncodeToString(dataDigest[:])})
			_, _ = h.Write([]byte("data\x00"))
		} else {
			_, _ = h.Write([]byte("reference\x00"))
		}
		canonical, err := canonicalJSONMap(descriptor)
		if err != nil {
			canonical = raw
		}
		_, _ = h.Write(canonical)
	}
	fingerprint, _ := json.Marshal(map[string]string{"sha256": hex.EncodeToString(h.Sum(nil))})
	return fingerprint
}

func decodeImageDataURL(url string) (string, []byte, bool) {
	media, encoded, found := strings.Cut(url, ",")
	const suffix = ";base64"
	if !found || !strings.HasPrefix(strings.ToLower(media), "data:") || !strings.HasSuffix(strings.ToLower(media), suffix) {
		return "", nil, false
	}
	encoding := base64.RawStdEncoding.Strict()
	if strings.HasSuffix(strings.TrimRight(encoded, "\r\n"), "=") {
		encoding = base64.StdEncoding.Strict()
	}
	data, err := encoding.DecodeString(encoded)
	return media[:len(media)-len(suffix)], data, err == nil
}
