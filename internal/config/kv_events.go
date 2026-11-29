package config

import (
	"errors"
	"net"
	"net/url"
	"time"
)

type KVEventsConf struct {
	Enabled            bool   `yaml:"enabled"`
	Mode               string `yaml:"mode"`
	ReconnectMS        int    `yaml:"reconnect_ms"`
	StaleAfterMS       int    `yaml:"stale_after_ms"`
	ChurnHalfLifeMS    int    `yaml:"churn_half_life_ms"`
	MaxConfirmedBlocks int    `yaml:"max_confirmed_blocks"`
	NativeHasherURL    string `yaml:"native_hasher_url"`
	NativeHasherToken  string `yaml:"native_hasher_token"`
}

func (c KVEventsConf) ReconnectInterval() time.Duration {
	if c.ReconnectMS == 0 {
		return 250 * time.Millisecond
	}
	return time.Duration(c.ReconnectMS) * time.Millisecond
}

func (c KVEventsConf) StaleInterval() time.Duration {
	if c.StaleAfterMS == 0 {
		return 5 * time.Second
	}
	return time.Duration(c.StaleAfterMS) * time.Millisecond
}

func (c *Config) validateKVEvents() error {
	k := c.Prefix.KVEvents
	var errs []error
	if k.Mode != "" && k.Mode != "sse" && k.Mode != "push" {
		errs = append(errs, errors.New("prefix.kv_events.mode must be sse or push"))
	}
	if k.ReconnectMS != 0 && (k.ReconnectMS < 10 || k.ReconnectMS > 30000) {
		errs = append(errs, errors.New("prefix.kv_events.reconnect_ms must be in [10,30000]"))
	}
	if k.StaleAfterMS != 0 && (k.StaleAfterMS < 100 || k.StaleAfterMS > 180000) {
		errs = append(errs, errors.New("prefix.kv_events.stale_after_ms must be in [100,180000]"))
	}
	if k.ChurnHalfLifeMS != 0 && (k.ChurnHalfLifeMS < 100 || k.ChurnHalfLifeMS > 180000) {
		errs = append(errs, errors.New("prefix.kv_events.churn_half_life_ms must be in [100,180000]"))
	}
	if k.MaxConfirmedBlocks < 0 || k.MaxConfirmedBlocks > 65536 {
		errs = append(errs, errors.New("prefix.kv_events.max_confirmed_blocks must be in [0,65536]"))
	}
	if k.NativeHasherURL != "" {
		u, err := url.Parse(k.NativeHasherURL)
		if err != nil || u.Scheme != "http" || !net.ParseIP(u.Hostname()).IsLoopback() || u.User != nil ||
			u.Path != "/v1/native-blocks" || u.RawQuery != "" || u.Fragment != "" {
			errs = append(errs, errors.New("prefix.kv_events.native_hasher_url must be a loopback HTTP /v1/native-blocks endpoint"))
		}
	}
	if k.Enabled && (!c.PrefixEnabled() || c.Prefix.BlockRunes == 0) {
		errs = append(errs, errors.New("prefix.kv_events requires enabled prefix affinity with positive prefix.block_runes"))
	}
	return errors.Join(errs...)
}
