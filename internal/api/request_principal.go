package api

import (
	"maas-smart-gateway/internal/cache"
	"net"
	"net/http"
	"strings"
)

// Principal 是一次请求已确认的身份。
//
// 它由**鉴权结果**派生，而不是由请求头声明：租户标识是缓存键的第一维度、
// 也是限流的计价单位，一旦可以由调用方自选，就等于允许任何持有合法密钥的
// 调用方读写别人的缓存命名空间、消耗别人的配额。
type Principal struct {
	// TenantID 是缓存隔离与限流的维度。不可由调用方直接指定。
	TenantID string
	// KeyID 是身份来源标识（密钥哈希或 "anonymous"），用于审计与诊断。
	KeyID string
	// Source 说明租户标识是怎么来的，取值：
	//   "key_map"      来自配置的 key_tenants 映射
	//   "trusted_proxy" 来自可信代理转发的 X-Tenant-Id
	//   "key_hash"     由密钥哈希兜底派生
	//   "anonymous"    匿名模式
	//
	// 单独记录它的理由是排障：当"某个租户的缓存命中率异常"时，
	// 第一件要确认的就是这个租户标识到底是谁给的。
	Source string
}

// principalFromRequest 在鉴权之后构造身份。
//
// 取值优先级（与旧实现的关键差别在顺序上）：
//
//  1. 配置里的 key_tenants 映射 —— 显式、可审计，是生产上的正路；
//  2. **仅当请求来自可信代理时**才采信 X-Tenant-Id；
//  3. 否则用密钥哈希派生（不同密钥天然隔离，且不可伪造）。
//
// 旧实现把 X-Tenant-Id 放在第一位且不做来源校验，任何调用方都能
// 通过一个请求头把自己的租户改成别人的——缓存隔离与租户限流同时失效。
func (s *Server) principalFromRequest(r *http.Request) Principal {
	key := extractAPIKey(r)

	if key != "" {
		s.identityMu.RLock()
		tenant, mapped := s.keyTenants[key]
		s.identityMu.RUnlock()
		if mapped && tenant != "" {
			return Principal{TenantID: tenant, KeyID: cache.ShortHash(key, 16), Source: "key_map"}
		}
	}

	if key == "" {
		// 匿名模式（仅开发环境）：所有匿名请求共享一个命名空间。
		// 生产必须启用鉴权，因此不会走到这里。
		return Principal{TenantID: "anonymous", KeyID: "anonymous", Source: "anonymous"}
	}

	keyID := cache.ShortHash(key, 16)
	if v := strings.TrimSpace(r.Header.Get("X-Tenant-Id")); v != "" && s.fromTrustedProxy(r) {
		return Principal{TenantID: v, KeyID: keyID, Source: "trusted_proxy"}
	}

	return Principal{TenantID: "key:" + keyID, KeyID: keyID, Source: "key_hash"}
}

// fromTrustedProxy 判断请求是否来自配置中的可信反向代理。
//
// 未配置 trusted_proxies 时一律返回 false（不采信任何自带的租户头）——
// 默认安全：忘了配置的后果是"租户头被忽略"，而不是"租户头可伪造"。
func (s *Server) fromTrustedProxy(r *http.Request) bool {
	s.identityMu.RLock()
	proxies := s.trustedProxies
	s.identityMu.RUnlock()
	if len(proxies) == 0 {
		return false
	}

	// 只认 TCP 对端地址，绝不能用 clientIP(r)：
	// clientIP 在没有 XFF 时才回落到 RemoteAddr，而 X-Forwarded-For 是
	// 调用方可以任意伪造的头。拿它判断"是否来自可信代理"，等于让任何
	// 持合法业务密钥的人自封为可信代理，再用 X-Tenant-Id 冒充任意租户。
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	for _, p := range proxies {
		if p == host {
			return true
		}
		// 支持 CIDR 写法（例如 10.0.0.0/8）。
		if _, ipnet, err := net.ParseCIDR(p); err == nil {
			if ip := net.ParseIP(host); ip != nil && ipnet.Contains(ip) {
				return true
			}
		}
	}
	return false
}
