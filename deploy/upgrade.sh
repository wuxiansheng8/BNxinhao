#!/usr/bin/env bash
set -euo pipefail

INSTALL_DIR="/opt/bnxinhao"
if [ ! -d "${INSTALL_DIR}" ] && [ -f "./docker-compose.yml" ]; then
  INSTALL_DIR="$(pwd)"
fi

# 自动获取 VPS root 权限，无需用户手工执行 chmod +x
if [ "${EUID:-$(id -u)}" -ne 0 ]; then
  if command -v sudo >/dev/null 2>&1; then
    exec sudo -E bash "$0" "$@"
  else
    echo "错误：需要 root 权限或 sudo 执行升级。"
    exit 1
  fi
fi

cd "${INSTALL_DIR}"
# 安全提取 WEB_PORT，不使用 source .env 以防止密码中含 $ / & / 括号等特殊字符导致脚本报错
WEB_PORT=$(grep -E '^WEB_PORT=' .env 2>/dev/null | head -n1 | cut -d= -f2- | tr -d '\r"'\''' || true)
WEB_PORT="${WEB_PORT:-8080}"

echo "=================================================="
echo "   BNxinhao 信号狙击机器人 · 安全一键升级"
echo "=================================================="

# 1. 检查磁盘剩余空间（至少保留 1.5GB 用于 Docker 构建与在线备份）
AVAIL_KB=$(df -Pk "${INSTALL_DIR}" | awk 'NR==2 {print $4}')
if [ "${AVAIL_KB}" -lt 1500000 ]; then
  echo "❌ 可用磁盘空间不足 1.5GB，请清理后重试。"
  exit 1
fi

# 2. 保留当前运行镜像作为回滚基线
IMAGE_REF="ghcr.io/wuxiansheng8/bnxinhao:latest"
ROLLBACK_REF="ghcr.io/wuxiansheng8/bnxinhao:rollback"
HAS_ROLLBACK=0
if docker image inspect "${IMAGE_REF}" >/dev/null 2>&1; then
  docker tag "${IMAGE_REF}" "${ROLLBACK_REF}"
  HAS_ROLLBACK=1
  echo ">>> 已锁定当前版本镜像 ${ROLLBACK_REF} 作为安全回滚基线"
fi

# 3. 拉取 GitHub 最新代码
echo ">>> 拉取 GitHub 最新代码..."
git fetch --all
git reset --hard origin/main

# 4. 优先拉取 GHCR 预构建成品镜像（拉取期间旧容器继续正常监控，约 10 秒完成）；不可用时回退本地构建
echo ">>> 拉取最新预构建镜像 (${IMAGE_REF})..."
if ! docker compose pull; then
  echo ">>> 预构建镜像拉取失败，自动回退至本机编译构建..."
  docker compose build
fi

# 5. 构建成功后，严格暂停旧容器新开仓并执行 SQLite 一致性在线热备份 (VACUUM INTO)，任一步失败即中止升级
BACKUP_NAME="sniper_$(date -u +%Y%m%d_%H%M%S).db.bak"
BACKUP_CREATED=0
if docker ps --format '{{.Names}}' | grep -q '^bnxinhao-sniper$'; then
  echo ">>> 暂停旧容器新开仓，并执行 SQLite 一致性在线热备份..."
  if ! docker exec bnxinhao-sniper sh -c "curl -fsS -X POST http://127.0.0.1:${WEB_PORT}/api/local/pause" >/dev/null; then
    echo "❌ 暂停旧容器新开仓失败，为保障资金安全已中止升级！"
    exit 1
  fi
  if ! docker exec bnxinhao-sniper sh -c "curl -fsS -X POST -H 'Content-Type: application/json' -d '{\"path\":\"/data/backups/${BACKUP_NAME}\"}' http://127.0.0.1:${WEB_PORT}/api/local/backup" >/dev/null; then
    echo "❌ SQLite 在线热备份 (VACUUM INTO) 失败，已中止升级！"
    exit 1
  fi
  BACKUP_CREATED=1
  echo ">>> 已生成一致性数据库备份: ${INSTALL_DIR}/data/backups/${BACKUP_NAME}"
fi

# 6. 秒级切换启动新版本容器
echo ">>> 启动新版本容器..."
docker compose up -d --no-build --remove-orphans

# 7. 严格等待新容器健康检查通过且完成启动持仓/意图对账 (reconciling=false && reconcile_ok=true)
echo ">>> 校验新容器健康状态与币安持仓对账..."
OK=0
LAST_HEALTH=""
for i in $(seq 1 30); do
  LAST_HEALTH=$(curl -fsS "http://127.0.0.1:${WEB_PORT}/api/health" 2>/dev/null || true)
  if echo "${LAST_HEALTH}" | grep -q '"ok":true' && echo "${LAST_HEALTH}" | grep -q '"reconciling":false' && echo "${LAST_HEALTH}" | grep -q '"reconcile_ok":true'; then
    OK=1
    break
  fi
  sleep 2
done

if [ "${OK}" -eq 1 ]; then
  # 仅在健康检查与对账全部通过后，再清理旧悬空镜像
  docker image prune -f >/dev/null 2>&1 || true
  echo "=================================================="
  echo " ✅ 升级完成！前端与后端已同步至最新版本且对账通过"
  if [ "${BACKUP_CREATED}" -eq 1 ]; then
    echo " 数据库一致性备份: ${INSTALL_DIR}/data/backups/${BACKUP_NAME}"
  fi
  echo "=================================================="
  exit 0
fi

# 8. 升级失败自动安全回滚（同时恢复上一版本镜像与升级前一致性数据库备份）
echo "❌ 新版本健康检查或对账未通过（最后响应: ${LAST_HEALTH:-无响应}），正在执行自动回滚..."
if [ "${HAS_ROLLBACK}" -eq 1 ]; then
  docker compose down || true
  if [ "${BACKUP_CREATED}" -eq 1 ] && [ -f "${INSTALL_DIR}/data/backups/${BACKUP_NAME}" ]; then
    echo ">>> 正在从一致性备份恢复升级前数据库..."
    rm -f "${INSTALL_DIR}/data/sniper.db-wal" "${INSTALL_DIR}/data/sniper.db-shm"
    cp -f "${INSTALL_DIR}/data/backups/${BACKUP_NAME}" "${INSTALL_DIR}/data/sniper.db"
  fi
  docker tag "${ROLLBACK_REF}" "${IMAGE_REF}"
  docker compose up -d --no-build --remove-orphans
  echo "⚠️ 已回滚到上一个可运行镜像与数据库备份，请运行 docker compose logs -f 排查原因。"
fi
exit 1
