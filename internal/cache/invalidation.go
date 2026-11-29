package cache

import (
	"context"
	"encoding/json"
	"time"
)

// versionInvalidation 是跨副本传播的版本围栏。消息只包含不可逆的稳定
// 哈希作用域，不携带模型名、版本名、提示词或响应内容。
type versionInvalidation struct {
	ModelScope   string `json:"model_scope"`
	VersionScope string `json:"version_scope"`
}

const invalidationChannelSuffix = "l1-invalidation"

func (o *Orchestrator) invalidationChannel() string {
	if store, ok := o.l2.(*redisStore); ok {
		return store.prefix + invalidationChannelSuffix
	}
	return DefaultRedisKeyPrefix + invalidationChannelSuffix
}

// ActivateModelVersion 将一个模型切换到 revision，并定向清掉该模型的 L1。
// Redis L2 下会把同一围栏发布给其它副本；回滚就是以原 revision 再调用一次，
// 因此没有删除 L2 的窗口，也不会让旧在途结果覆盖回滚后的版本。
func (o *Orchestrator) ActivateModelVersion(model, revision string) {
	if o == nil {
		return
	}
	o.applyVersionInvalidation(versionInvalidation{
		ModelScope:   modelScope(model),
		VersionScope: versionScope(model, revision),
	})
	o.publishInvalidation(versionInvalidation{
		ModelScope:   modelScope(model),
		VersionScope: versionScope(model, revision),
	})
}

// RetireModel 使已下线模型的在途旧请求失去写缓存资格，并清掉本地 L1。
func (o *Orchestrator) RetireModel(model string) {
	if o == nil {
		return
	}
	e := versionInvalidation{ModelScope: modelScope(model)}
	o.applyVersionInvalidation(e)
	o.publishInvalidation(e)
}

func (o *Orchestrator) applyVersionInvalidation(e versionInvalidation) {
	if o == nil || e.ModelScope == "" {
		return
	}
	o.activeVersions.Store(e.ModelScope, e.VersionScope)
	if l1, ok := o.l1.(interface{ invalidateModelScope(string) int }); ok {
		o.invalidations.Add(int64(l1.invalidateModelScope(e.ModelScope)))
	}
}

func (o *Orchestrator) publishInvalidation(e versionInvalidation) {
	rs, ok := o.l2.(*redisStore)
	if !ok {
		return
	}
	payload, err := json.Marshal(e)
	if err != nil {
		o.storeErrors.Add(1)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := rs.Client().Publish(ctx, o.invalidationChannel(), payload).Err(); err != nil {
		// 版本化键本身仍保证不会串答案；通知失败只会延迟其它副本的 L1 回收。
		o.storeErrors.Add(1)
	}
}

// RunInvalidationSubscriber 阻塞订阅跨副本 L1 失效消息，直到 ctx 结束。
// 内存 L2 下立即返回；Redis Pub/Sub 自带断线重连，收到非法消息则忽略。
func (o *Orchestrator) RunInvalidationSubscriber(ctx context.Context) {
	if o == nil {
		return
	}
	rs, ok := o.l2.(*redisStore)
	if !ok {
		return
	}
	pubsub := rs.Client().Subscribe(ctx, o.invalidationChannel())
	defer pubsub.Close()
	ch := pubsub.Channel()
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			var e versionInvalidation
			if json.Unmarshal([]byte(msg.Payload), &e) == nil {
				o.applyVersionInvalidation(e)
			}
		}
	}
}
