package gateway

import (
	"sort"
	"sync"
	"time"

	"github.com/rlds/model-relay/store"
)

// Router picks the candidate channels for a requested model name
// (对应 one-api 的 ability 表思想：按 priority 分层，层内按 weight 负载均衡).
type Router struct {
	mu  sync.Mutex
	rnd *randWrapper
}

func NewRouter() *Router {
	return &Router{rnd: newRandWrapper(time.Now().UnixNano())}
}

// Route modes for token-level switching policy.
const (
	RouteAuto     = "auto"     // 按模型匹配候选 + 同层加权分摊 + 故障切换（默认）
	RouteFailover = "failover" // 固定最高优先级渠道，故障/熔断才切换
	RouteAny      = "any"      // 全渠道全模型：所有启用渠道都是候选
)

// SelectCandidates 以默认 auto 模式选择候选。
func (r *Router) SelectCandidates(channels []*store.Channel, model string) []*store.Channel {
	return r.SelectCandidatesMode(channels, model, RouteAuto)
}

// SelectCandidatesMode filters enabled channels serving `model` and returns
// them in failover order. 命中规则分两级：
//
//  1. 严格命中（首选）：model_name / models 列表 / aliases 任一匹配 ——
//     渠道明确声明支持该模型，上游模型名按声明解析
//  2. 模型优先级次选（严格命中无人时）：按渠道 model_priorities 里该模型
//     的优先级（缺省 0）与渠道 priority 排序取候选 —— 用于"没有指定/没有
//     严格匹配上"的场景，让多模型渠道按声明的模型优先级承接请求
//
// mode:
//   - auto:     同优先级加权随机分摊负载
//   - failover: 严格按优先级排序，不做加权分摊（固定渠道，只有不可用时
//     才落到下一个）
//   - any:      跳过模型过滤，所有启用渠道都是候选（model == "auto" 同效）
func (r *Router) SelectCandidatesMode(channels []*store.Channel, model string, mode string) []*store.Channel {
	var strict []*store.Channel // 严格命中
	var loose []looseCandidate  // 模型优先级次选
	all := model == "auto" || mode == RouteAny
	for _, c := range channels {
		if !c.Enabled {
			continue
		}
		if all || c.ModelName == model || c.Models.Contains(model) || c.Aliases.Contains(model) {
			strict = append(strict, c)
			continue
		}
		if all {
			continue
		}
		if mp, ok := c.ModelPriorities[model]; ok {
			loose = append(loose, looseCandidate{ch: c, modelPriority: mp})
		}
	}
	if len(strict) > 0 {
		return orderCandidates(r, strict, mode)
	}
	if len(loose) == 0 {
		return nil
	}
	// 次选排序：模型优先级 desc → 渠道 priority desc（模型优先级占主导）
	sort.SliceStable(loose, func(i, j int) bool {
		if loose[i].modelPriority != loose[j].modelPriority {
			return loose[i].modelPriority > loose[j].modelPriority
		}
		return loose[i].ch.Priority > loose[j].ch.Priority
	})
	ordered := make([]*store.Channel, 0, len(loose))
	for _, lc := range loose {
		ordered = append(ordered, lc.ch)
	}
	// failover 语义保持：固定顺序；auto 下同模型优先级层内仍加权分摊
	if mode == RouteFailover {
		return ordered
	}
	return r.shuffleByLayers(ordered, func(i, j *store.Channel) bool { return false })
}

type looseCandidate struct {
	ch            *store.Channel
	modelPriority int
}

// orderCandidates 按渠道 priority 降序（stable）返回；auto 模式下同层加权混洗。
func orderCandidates(r *Router, matched []*store.Channel, mode string) []*store.Channel {
	sort.SliceStable(matched, func(i, j int) bool { return matched[i].Priority > matched[j].Priority })
	if mode == RouteFailover {
		return matched
	}
	return r.shuffleByLayers(matched, nil)
}

// shuffleByLayers 分层加权混洗；less 非空时为额外层内排序键（当前未用）。
func (r *Router) shuffleByLayers(chs []*store.Channel, less func(a, b *store.Channel) bool) []*store.Channel {
	var out []*store.Channel
	rest := chs
	for {
		layer, remaining := splitTopLayer(rest)
		if len(layer) == 0 {
			break
		}
		out = append(out, weightedShuffle(r.rnd, layer)...)
		rest = remaining
	}
	return out
}

// splitTopLayer splits channels into those sharing the highest priority and
// the remainder.
func splitTopLayer(chs []*store.Channel) (layer, rest []*store.Channel) {
	if len(chs) == 0 {
		return nil, nil
	}
	top := chs[0].Priority
	for _, c := range chs {
		if c.Priority == top {
			layer = append(layer, c)
		} else {
			rest = append(rest, c)
		}
	}
	return layer, rest
}

// weightedShuffle returns the layer in a weight-respecting random order:
// repeatedly draw weighted-random picks without replacement.
func weightedShuffle(r *randWrapper, layer []*store.Channel) []*store.Channel {
	pool := make([]*store.Channel, len(layer))
	copy(pool, layer)
	out := make([]*store.Channel, 0, len(pool))
	for len(pool) > 0 {
		total := 0
		for _, c := range pool {
			w := c.Weight
			if w < 1 {
				w = 1
			}
			total += w
		}
		pick := r.intn(total)
		idx := 0
		for i, c := range pool {
			w := c.Weight
			if w < 1 {
				w = 1
			}
			if pick < w {
				idx = i
				break
			}
			pick -= w
		}
		out = append(out, pool[idx])
		pool = append(pool[:idx], pool[idx+1:]...)
	}
	return out
}

// AvailableModels returns the deduplicated, sorted set of external model
// names served by the enabled channels.
func AvailableModels(channels []*store.Channel) []string {
	seen := map[string]struct{}{"auto": {}} // auto = 任意可用渠道上游模型
	for _, c := range channels {
		if !c.Enabled {
			continue
		}
		seen[c.ModelName] = struct{}{}
		for _, m := range c.Models {
			seen[m] = struct{}{}
		}
		for _, a := range c.Aliases {
			seen[a] = struct{}{}
		}
	}
	out := make([]string, 0, len(seen))
	for m := range seen {
		out = append(out, m)
	}
	sort.Strings(out)
	return out
}
