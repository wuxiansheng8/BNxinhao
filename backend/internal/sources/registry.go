package sources

import (
	"context"
	"sync"

	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/logger"
)

// Registry 管理所有信号源适配器，统一扇入 RawMessage 并聚合实时健康状态。
type Registry struct {
	mu      sync.RWMutex
	sources []domain.SignalSource
	log     *logger.Logger
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

func NewRegistry(log *logger.Logger) *Registry {
	return &Registry{log: log}
}

func (r *Registry) Register(src domain.SignalSource) {
	r.mu.Lock()
	r.sources = append(r.sources, src)
	r.mu.Unlock()
}

func (r *Registry) ReplaceAll(srcs []domain.SignalSource) {
	r.mu.Lock()
	r.sources = srcs
	r.mu.Unlock()
}

// Start 启动所有已注册信号源，每个协程独立 panic 恢复，互不影响。
func (r *Registry) Start(parent context.Context, out chan<- domain.RawMessage) {
	r.Stop()
	ctx, cancel := context.WithCancel(parent)
	r.mu.Lock()
	r.cancel = cancel
	srcs := append([]domain.SignalSource(nil), r.sources...)
	r.mu.Unlock()

	for _, src := range srcs {
		s := src
		r.wg.Add(1)
		go func() {
			defer r.wg.Done()
			defer func() {
				if rec := recover(); rec != nil {
					r.log.Error("公告", "", "信号源 %s 发生异常恢复: %v", s.Label(), rec)
				}
			}()
			if err := s.Start(ctx, out); err != nil && ctx.Err() == nil {
				r.log.Warn("公告", "", "信号源 %s 已退出: %v", s.Label(), err)
			}
		}()
	}
	r.log.Info("系统", "", "信号源注册中心已启动，共加载 %d 个信号源适配器", len(srcs))
}

func (r *Registry) Stop() {
	r.mu.Lock()
	cancel := r.cancel
	r.cancel = nil
	r.mu.Unlock()
	if cancel != nil {
		cancel()
		r.wg.Wait()
	}
}

func (r *Registry) HealthList() []domain.SourceHealth {
	r.mu.RLock()
	srcs := append([]domain.SignalSource(nil), r.sources...)
	r.mu.RUnlock()
	res := make([]domain.SourceHealth, 0, len(srcs))
	for _, s := range srcs {
		res = append(res, s.Status())
	}
	return res
}
