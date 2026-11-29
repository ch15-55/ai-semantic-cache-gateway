package api

import (
	"maas-smart-gateway/internal/config"
	"net/http"
	"strings"
)

// modelRevision 返回参与缓存键的模型版本标识。
//
// 权威来源是配置中的 cache_revision。旧配置没有该字段时，M0 会在加载时
// 兼容性回填 backend_model；接入层不再自行猜测版本语义。
func modelRevision(m *config.ModelConfig) string {
	if m == nil {
		return ""
	}
	if m.CacheRevision != "" {
		return m.CacheRevision
	}
	if m.BackendModel != "" {
		return m.BackendModel
	}
	return m.Name
}

// namespaceExtras 返回额外的命名空间维度。
//
// 对应任务书 9.2：模型版本、System Prompt、知识库版本或安全策略版本
// 变化时，切换命名空间即可让旧缓存整体失效，无需全量扫描删除。
func namespaceExtras(m *config.ModelConfig) map[string]string {
	if m == nil {
		return nil
	}
	out := map[string]string{}
	// 上下文容量参与命名空间：容量变化说明实例规格变了，
	// 对同一提示词的处理结果可能不同。
	if m.MaxContext > 0 {
		out["max_ctx"] = itoa64(int64(m.MaxContext))
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// wantsBypass 判断调用方是否显式要求绕过缓存。
func wantsBypass(r *http.Request) bool {
	v := strings.ToLower(strings.TrimSpace(r.Header.Get(headerCacheControl)))
	switch v {
	case "no-cache", "no-store", "bypass":
		return true
	}
	return false
}
