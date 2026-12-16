#!/usr/bin/env bash
set -euo pipefail

REPO_URL="https://github.com/wuxiansheng8/BNxinhao.git"
RAW_INSTALL_URL="https://raw.githubusercontent.com/wuxiansheng8/BNxinhao/main/deploy/install.sh"
INSTALL_DIR="/opt/bnxinhao"

# 自动提权（兼容 bash <(curl ...) 管道执行，避免 sudo 关闭 /dev/fd/* 报错）
if [ "${EUID:-$(id -u)}" -ne 0 ]; then
  if command -v sudo >/dev/null 2>&1; then
    if [ -f "$0" ] && [[ "$0" != /dev/fd/* ]] && [[ "$0" != /proc/* ]]; then
      exec sudo -E bash "$0" "$@"
    else
      TMP_SCRIPT="/tmp/bnxinhao_install_$$.sh"
      curl -fsSL "${RAW_INSTALL_URL}" -o "${TMP_SCRIPT}"
      exec sudo -E bash "${TMP_SCRIPT}" "$@"
    fi
  else
    echo "错误：需要 root 权限或 sudo 才能安装系统依赖。"
    exit 1
  fi
fi

echo "=================================================="
echo "   BNxinhao 信号狙击机器人 · Debian 13 一键安装向导"
echo "=================================================="

# 1. 检查并安装基础依赖与 chrony 时间同步
export DEBIAN_FRONTEND=noninteractive
apt-get update -y
apt-get install -y curl git ca-certificates gnupg chrony

systemctl enable chrony >/dev/null 2>&1 || true
systemctl restart chrony >/dev/null 2>&1 || true

# 2. 检查并按 Docker 官方 Debian 仓库安装 Docker + Compose 插件
if ! command -v docker >/dev/null 2>&1; then
  echo ">>> 未检测到 Docker，正在按官方文档安装 Docker Engine..."
  install -m 0755 -d /etc/apt/keyrings
  curl -fsSL https://download.docker.com/linux/debian/gpg -o /etc/apt/keyrings/docker.asc
  chmod a+r /etc/apt/keyrings/docker.asc
  . /etc/os-release
  echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/debian ${VERSION_CODENAME} stable" > /etc/apt/sources.list.d/docker.list
  apt-get update -y
  apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
fi

systemctl enable docker >/dev/null 2>&1 || true
systemctl start docker

# 3. 极简交互（仅询问 3 个问题：网页端口、网页账号、网页密码）
read -rp "请输入网页访问端口 [默认 8080]: " INPUT_PORT </dev/tty
WEB_PORT="${INPUT_PORT:-8080}"

read -rp "请输入网页登录账号 [默认 admin]: " INPUT_USER </dev/tty
ADMIN_USER="${INPUT_USER:-admin}"

while true; do
  read -rsp "请输入网页登录密码 (至少6位): " ADMIN_PASS </dev/tty
  echo ""
  if [ ${#ADMIN_PASS} -ge 6 ]; then
    break
  fi
  echo "密码长度不足 6 位，请重新输入。"
done

# 4. 拉取最新仓库代码
if [ -d "${INSTALL_DIR}/.git" ]; then
  echo ">>> 检测到已有目录，更新代码..."
  git -C "${INSTALL_DIR}" fetch --all
  git -C "${INSTALL_DIR}" reset --hard origin/main
else
  rm -rf "${INSTALL_DIR}"
  git clone "${REPO_URL}" "${INSTALL_DIR}"
fi

cd "${INSTALL_DIR}"
mkdir -p data/backups

# 5. 生成或保留高强度主密钥（重装时保留旧 MASTER_KEY 防止已加密 API 密钥失效）并安全写入 .env
EXISTING_KEY=""
if [ -f .env ]; then
  EXISTING_KEY=$(grep -E '^MASTER_KEY=' .env 2>/dev/null | head -n1 | cut -d= -f2- | tr -d '\r' || true)
fi
if [ -n "${EXISTING_KEY}" ]; then
  MASTER_KEY="${EXISTING_KEY}"
  echo ">>> 检测到已有加密主密钥，已自动保留以兼容现有数据库。"
else
  MASTER_KEY=$(head -c 32 /dev/urandom | base64 | tr -d '\n')
fi

{
  printf 'WEB_PORT=%s\n' "${WEB_PORT}"
  printf 'ADMIN_USER=%s\n' "${ADMIN_USER}"
  printf 'ADMIN_PASS=%s\n' "${ADMIN_PASS}"
  printf 'MASTER_KEY=%s\n' "${MASTER_KEY}"
  printf 'DATA_DIR=/data\n'
  printf 'SQLITE_SYNCHRONOUS=NORMAL\n'
} > .env
chmod 600 .env

# 6. 优先拉取 GHCR 预构建成品镜像（约 10 秒完成，零本地编译负载）；若尚未发布则自动回退本地构建
echo ">>> 正在拉取预构建成品镜像 (ghcr.io/wuxiansheng8/bnxinhao:latest)..."
if docker compose pull; then
  docker compose up -d --no-build
else
  echo ">>> 预构建镜像暂不可用，自动切换本机编译构建（首次约 1~3 分钟）..."
  docker compose up -d --build
fi

# 7. 注册免 chmod +x 的全局一键升级命令 sniper-upgrade
cat > /usr/local/bin/sniper-upgrade <<'EOF'
#!/usr/bin/env bash
exec bash /opt/bnxinhao/deploy/upgrade.sh "$@"
EOF
chmod +x /usr/local/bin/sniper-upgrade

# 8. 等待健康检查
echo ">>> 等待服务启动..."
for i in $(seq 1 30); do
  if curl -fsS "http://127.0.0.1:${WEB_PORT}/api/health" >/dev/null 2>&1; then
    SERVER_IP=$(curl -fsS -4 https://api.ipify.org 2>/dev/null || hostname -I | awk '{print $1}')
    echo "=================================================="
    echo " ✅ 安装成功！服务已在 Docker 中运行"
    echo " 访问地址: http://${SERVER_IP}:${WEB_PORT}"
    echo " 登录账号: ${ADMIN_USER}"
    echo " 以后升级只需在任意目录输入: sniper-upgrade"
    echo "=================================================="
    exit 0
  fi
  sleep 2
done

echo "⚠️ 容器启动超时，请运行 docker compose logs -f 查看日志"
exit 1
