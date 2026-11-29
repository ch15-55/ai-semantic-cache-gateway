package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
)

// writeTrace 把轨迹写成 JSONL。
//
// 用 JSONL 而不是 CSV：System Prompt 里有换行与逗号，CSV 转义后人类不可读，
// 而"能直接被眼睛检查"是轨迹存在的意义之一。
func writeTrace(recs []TraceRecord, path string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	w := bufio.NewWriterSize(f, 1<<20)
	defer func() { _ = w.Flush() }()

	enc := json.NewEncoder(w)
	for _, r := range recs {
		if err := enc.Encode(r); err != nil {
			return err
		}
	}
	return nil
}

// readTrace 读回轨迹。
func readTrace(path string) ([]TraceRecord, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	var out []TraceRecord
	systems := make(map[string]string)
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 1<<20), 8<<20)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var r TraceRecord
		if err := json.Unmarshal(line, &r); err != nil {
			return nil, fmt.Errorf("轨迹第 %d 行解析失败: %w", len(out)+1, err)
		}
		if shared, ok := systems[r.System]; ok {
			r.System = shared
		} else {
			systems[r.System] = r.System
		}
		out = append(out, r)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("轨迹为空: %s", path)
	}
	if err := validateTraceIdentity(out); err != nil {
		return nil, err
	}
	return out, nil
}
