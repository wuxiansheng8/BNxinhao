package logger

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
)

// Sink 定义异步持久化回调，避免 logger 直接耦合 store 实现。
type Sink interface {
	EnqueueLog(entry domain.LogEntry)
}

// Logger 提供全中文、精确到毫秒、最新置顶的内存缓冲与实时推送日志服务。
type Logger struct {
	mu          sync.RWMutex
	ring        []domain.LogEntry
	maxRing     int
	seq         atomic.Int64
	sink        Sink
	broadcaster func(entry domain.LogEntry)
	secrets     []string
}

// New 创建日志实例。
func New(maxRing int) *Logger {
	if maxRing <= 0 {
		maxRing = 500
	}
	return &Logger{
		ring:    make([]domain.LogEntry, 0, maxRing),
		maxRing: maxRing,
	}
}

// BindSink 绑定异步数据库落盘接收器。
func (l *Logger) BindSink(s Sink) {
	l.mu.Lock()
	l.sink = s
	l.mu.Unlock()
}

// BindBroadcaster 绑定前端 WebSocket 实时广播回调。
func (l *Logger) BindBroadcaster(fn func(domain.LogEntry)) {
	l.mu.Lock()
	l.broadcaster = fn
	l.mu.Unlock()
}

// RegisterSensitiveStrings 注册需要强制脱敏的密钥字符串，防止误入日志。
func (l *Logger) RegisterSensitiveStrings(values ...string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	cleaned := make([]string, 0, len(values))
	for _, v := range values {
		v = strings.TrimSpace(v)
		if len(v) >= 6 {
			cleaned = append(cleaned, v)
		}
	}
	l.secrets = cleaned
}

func (l *Logger) sanitize(msg string) string {
	l.mu.RLock()
	secrets := l.secrets
	l.mu.RUnlock()
	for _, s := range secrets {
		if strings.Contains(msg, s) {
			msg = strings.ReplaceAll(msg, s, "***已脱敏***")
		}
	}
	return msg
}

func (l *Logger) log(level, module, traceID, format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	msg = l.sanitize(msg)
	entry := domain.LogEntry{
		ID:      l.seq.Add(1),
		TsMs:    time.Now().UTC().UnixMilli(),
		Level:   level,
		Module:  module,
		TraceID: traceID,
		Message: msg,
	}

	l.mu.Lock()
	if len(l.ring) >= l.maxRing {
		copy(l.ring, l.ring[1:])
		l.ring[len(l.ring)-1] = entry
	} else {
		l.ring = append(l.ring, entry)
	}
	sink := l.sink
	bc := l.broadcaster
	l.mu.Unlock()

	if sink != nil {
		sink.EnqueueLog(entry)
	}
	if bc != nil {
		bc(entry)
	}
}

func (l *Logger) Info(module, traceID, format string, args ...any) {
	l.log("INFO", module, traceID, format, args...)
}

func (l *Logger) Warn(module, traceID, format string, args ...any) {
	l.log("WARN", module, traceID, format, args...)
}

func (l *Logger) Error(module, traceID, format string, args ...any) {
	l.log("ERROR", module, traceID, format, args...)
}

// RecentNewestFirst 返回内存缓冲中按时间倒序（最新在前）的日志。
func (l *Logger) RecentNewestFirst(limit int) []domain.LogEntry {
	l.mu.RLock()
	defer l.mu.RUnlock()
	n := len(l.ring)
	if limit <= 0 || limit > n {
		limit = n
	}
	out := make([]domain.LogEntry, 0, limit)
	for i := n - 1; i >= n-limit; i-- {
		out = append(out, l.ring[i])
	}
	return out
}
