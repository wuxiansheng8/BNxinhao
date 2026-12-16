# 阶段 1：在宿主机原生架构构建 Vue 3 前端静态产物（纯静态资源，与目标 CPU 架构无关）
FROM --platform=$BUILDPLATFORM node:22-alpine AS frontend-builder
WORKDIR /app/frontend
COPY frontend/package*.json ./
RUN npm ci
COPY frontend/ ./
RUN npm run build

# 阶段 2：在宿主机原生架构交叉编译 Go 单体二进制 (CGO_ENABLED=0，免模拟极速编译 amd64/arm64)
FROM --platform=$BUILDPLATFORM golang:1.24-alpine AS backend-builder
ARG TARGETOS=linux
ARG TARGETARCH=amd64
WORKDIR /app/backend
COPY backend/go.mod backend/go.sum* ./
RUN go mod download
COPY backend/ ./
RUN rm -rf webembed/dist/*
COPY --from=frontend-builder /app/frontend/dist ./webembed/dist
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o /sniper ./cmd/sniper

# 阶段 3：极简运行时镜像（约 25MB，原生支持 amd64 与 AWS Graviton arm64）
FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata curl
WORKDIR /app
COPY --from=backend-builder /sniper /usr/local/bin/sniper
RUN mkdir -p /data/backups
ENV DATA_DIR=/data
ENTRYPOINT ["/usr/local/bin/sniper"]
