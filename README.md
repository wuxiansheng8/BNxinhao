# BNxinhao · 极速公告信号狙击机器人

基于 **Go + Gin + SQLite WAL + Vue 3 (液态玻璃 UI)** 构建的高响应加密货币交易所公告信号狙击系统，默认部署于 **Debian 13 + Docker**（推荐 AWS 东京 `ap-northeast-1`）。

> 完整架构设计、官方接口核查、四大铁律与变更日志请见：[开发文档.md](./开发文档.md)

## 快速部署（Debian 13）

```bash
bash <(curl -fsSL https://raw.githubusercontent.com/wuxiansheng8/BNxinhao/main/deploy/install.sh)
```

## 一键升级

安装完成后在服务器任意目录执行（无需 `chmod +x`）：

```bash
sniper-upgrade
```
