package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/wuxiansheng8/BNxinhao/backend/internal/config"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/engine"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/logger"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/store"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/strategy"
	"github.com/wuxiansheng8/BNxinhao/backend/internal/web"
)

func main() {
	cfg, err := config.LoadFromEnv()
	if err != nil {
		fmt.Fprintf(os.Stderr, "加载启动配置失败: %v\n", err)
		os.Exit(1)
	}

	st, err := store.Open(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "初始化 SQLite WAL 数据库失败: %v\n", err)
		os.Exit(1)
	}
	defer st.Close()

	log := logger.New(600)
	log.BindSink(st)

	strats, err := st.ListStrategies()
	if err != nil {
		fmt.Fprintf(os.Stderr, "加载策略列表失败: %v\n", err)
		os.Exit(1)
	}
	globalRisk := st.GetGlobalRisk()
	matcher := strategy.NewMatcher(strats, globalRisk)

	eng := engine.New(st, log, matcher)

	rootCtx, rootCancel := context.WithCancel(context.Background())
	defer rootCancel()

	if err := eng.Start(rootCtx); err != nil {
		fmt.Fprintf(os.Stderr, "启动交易引擎失败: %v\n", err)
		os.Exit(1)
	}

	srv := web.NewServer(cfg, st, log, eng)
	srv.StartBroadcaster(rootCtx)

	httpSrv := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		log.Info("系统", "", "Web 管理后台已监听端口 :%s", cfg.Port)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("系统", "", "HTTP 服务异常退出: %v", err)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	log.Warn("系统", "", "收到退出信号，正在优雅关闭服务与排空日志...")
	rootCancel()
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutCancel()
	_ = httpSrv.Shutdown(shutCtx)
	eng.Stop()
}
