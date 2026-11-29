package cache

import (
	"context"
	"time"

	"maas-smart-gateway/internal/estimate"
)

type semanticQueryBudgetKey struct{}

var semanticPromptEstimator = estimate.New()

func semanticPromptTokens(in SemanticInput) int {
	body := append([]byte("{\"messages\":"), in.NormalizedMessages...)
	body = append(body, '}')
	return semanticPromptEstimator.EstimateContextTokens(in.Model, body)
}

func (o SemanticOptions) lookupRequestBudgets(in SemanticInput) (query, syncBudget time.Duration) {
	if o.CompleteLookup {
		return 0, 0
	}
	query = max(o.lookupQueryBudget(), in.QueryBudget)
	syncBudget = max(o.lookupSyncBudget(), in.SyncBudget)
	if o.LongPromptTokens > 0 && o.LongPromptQueryBudget > 0 {
		if semanticPromptTokens(in) >= o.LongPromptTokens {
			query = min(query, o.LongPromptQueryBudget)
			if syncBudget == 0 {
				syncBudget = o.LongPromptQueryBudget
			} else {
				syncBudget = min(syncBudget, o.LongPromptQueryBudget)
			}
		}
	}
	return query, syncBudget
}

func (o SemanticOptions) lookupQueryBudgetFor(ctx context.Context) time.Duration {
	if o.CompleteLookup {
		return 0
	}
	if override, _ := ctx.Value(semanticQueryBudgetKey{}).(time.Duration); override > 0 {
		return override
	}
	return o.QueryBudget
}

// bindSyncBudget applies the shorter of the caller deadline and the configured
// budget. Shared workers remain separately owned by their waiter lifecycle.
func bindSyncBudget(parent context.Context, budget time.Duration) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	if budget <= 0 {
		return parent, func() {}
	}
	return context.WithTimeout(parent, budget)
}
