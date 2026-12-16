package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/domain"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/logger"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/store"
)

// Notifier 异步处理 Telegram 通知与 FlashDuty 电话告警（含 25 秒自动发 Ok 恢复与重启任务恢复）。
type Notifier struct {
	mu        sync.RWMutex
	tg        domain.TelegramSettings
	fd        domain.FlashDutySettings
	store     *store.Store
	log       *logger.Logger
	client    *http.Client
	cancel    context.CancelFunc
	wg        sync.WaitGroup
}

func NewNotifier(st *store.Store, log *logger.Logger) *Notifier {
	return &Notifier{
		tg:     st.GetTelegramSettings(),
		fd:     st.GetFlashDutySettings(),
		store:  st,
		log:    log,
		client: &http.Client{Timeout: 8 * time.Second},
	}
}

func (n *Notifier) Reload() {
	n.mu.Lock()
	n.tg = n.store.GetTelegramSettings()
	n.fd = n.store.GetFlashDutySettings()
	n.mu.Unlock()
}

func (n *Notifier) Start(parent context.Context) {
	ctx, cancel := context.WithCancel(parent)
	n.cancel = cancel
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				n.processPendingTasks(ctx)
			}
		}
	}()
}

func (n *Notifier) Stop() {
	if n.cancel != nil {
		n.cancel()
		n.wg.Wait()
	}
}

// SendTelegramAsync 异步推送 Telegram 消息，绝不阻塞交易主链路。
func (n *Notifier) SendTelegramAsync(category, text string) {
	n.mu.RLock()
	tg := n.tg
	n.mu.RUnlock()
	if !tg.Enabled || tg.BotToken == "" || tg.ChatID == "" {
		return
	}
	switch category {
	case "OPEN":
		if !tg.NotifyOnOpen {
			return
		}
	case "TP":
		if !tg.NotifyOnTP {
			return
		}
	case "CLOSE":
		if !tg.NotifyOnClose {
			return
		}
	case "ALERT":
		if !tg.NotifyOnAlert {
			return
		}
	}
	go func() {
		if err := n.sendTelegramDirect(tg.BotToken, tg.ChatID, text); err != nil {
			n.log.Warn("告警", "", "Telegram 推送失败: %v", err)
		}
	}()
}

func (n *Notifier) TestTelegram(botToken, chatID string) error {
	return n.sendTelegramDirect(botToken, chatID, "🔔 [BN信号狙击] Telegram 连通性测试成功！")
}

func (n *Notifier) sendTelegramDirect(token, chatID, text string) error {
	u := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", token)
	payload, _ := json.Marshal(map[string]string{
		"chat_id": chatID,
		"text":    text,
	})
	resp, err := n.client.Post(u, "application/json", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, string(b))
	}
	return nil
}

// TriggerFlashDutyCallAsync 开仓时立即发 Critical 电话告警，并持久化 N 秒后自动发 Ok 恢复的任务（防重启丢失、防电话堵塞）。
func (n *Notifier) TriggerFlashDutyCallAsync(traceID, title, desc string) {
	n.mu.RLock()
	fd := n.fd
	n.mu.RUnlock()
	if !fd.Enabled || fd.WebhookURL == "" {
		return
	}
	go func() {
		_ = n.triggerFlashDuty(fd, traceID, title, desc)
	}()
}

func (n *Notifier) TestFlashDuty(fd domain.FlashDutySettings) error {
	if fd.AutoResolveSec <= 0 {
		fd.AutoResolveSec = 25
	}
	return n.triggerFlashDuty(fd, "test-"+uuid.NewString()[:8], "FlashDuty 电话告警连通性测试", "这是一条测试告警，系统将在设定秒数后自动发送 Ok 恢复，避免电话堵塞。")
}

func (n *Notifier) triggerFlashDuty(fd domain.FlashDutySettings, traceID, title, desc string) error {
	alertKey := fmt.Sprintf("sniper_%s_%d", traceID, time.Now().UnixMilli())
	fullTitle := title
	if fd.TitlePrefix != "" {
		fullTitle = fd.TitlePrefix + " " + title
	}
	critPayload, _ := json.Marshal(map[string]any{
		"event_status": "Critical",
		"title_rule":   fullTitle,
		"alert_key":    alertKey,
		"description":  desc,
		"labels": map[string]string{
			"service": "signal-sniper",
		},
	})
	if err := n.postJSON(fd.WebhookURL, critPayload); err != nil {
		n.log.Error("告警", traceID, "FlashDuty 电话告警发送失败: %v", err)
		return err
	}

	delaySec := fd.AutoResolveSec
	if delaySec <= 0 {
		delaySec = 25
	}
	okPayload, _ := json.Marshal(map[string]any{
		"event_status": "Ok",
		"title_rule":   fullTitle,
		"alert_key":    alertKey,
		"description":  "自动恢复：避免堵塞后续开仓电话告警",
		"labels": map[string]string{
			"service": "signal-sniper",
		},
	})

	task := domain.NotificationTask{
		ID:            uuid.NewString(),
		Channel:       "FLASHDUTY",
		AlertKey:      alertKey,
		WebhookURL:    fd.WebhookURL,
		PayloadJSON:   string(okPayload),
		ScheduledAtMs: time.Now().UTC().Add(time.Duration(delaySec) * time.Second).UnixMilli(),
		Status:        "PENDING",
	}
	if err := n.store.SaveNotificationTask(task); err != nil {
		n.log.Error("告警", traceID, "持久化 FlashDuty Ok 恢复任务失败: %v", err)
	}
	n.log.Info("告警", traceID, "已触发 FlashDuty 电话告警 (alert_key=%s)，将于 %d 秒后自动发送 Ok 恢复", alertKey, delaySec)
	return nil
}

func (n *Notifier) processPendingTasks(ctx context.Context) {
	tasks, err := n.store.ListPendingNotificationTasks()
	if err != nil || len(tasks) == 0 {
		return
	}
	nowMs := time.Now().UTC().UnixMilli()
	for _, t := range tasks {
		if ctx.Err() != nil {
			return
		}
		if t.ScheduledAtMs > nowMs {
			continue
		}
		if err := n.postJSON(t.WebhookURL, []byte(t.PayloadJSON)); err != nil {
			t.RetryCount++
			if t.RetryCount >= 3 {
				t.Status = "FAILED"
			}
			_ = n.store.SaveNotificationTask(t)
			n.log.Warn("告警", "", "发送 FlashDuty Ok 恢复失败 (alert_key=%s, 第%d次): %v", t.AlertKey, t.RetryCount, err)
			continue
		}
		t.Status = "DONE"
		_ = n.store.SaveNotificationTask(t)
		n.log.Info("告警", "", "已自动发送 FlashDuty Ok 恢复事件 (alert_key=%s)", t.AlertKey)
	}
}

func (n *Notifier) postJSON(url string, body []byte) error {
	resp, err := n.client.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, string(b))
	}
	return nil
}
