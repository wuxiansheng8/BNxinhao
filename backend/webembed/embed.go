package webembed

import (
	"embed"
	"io/fs"
)

//go:embed all:dist
var distFS embed.FS

// DistFS 返回内嵌的 Vue 3 静态构建目录，保证升级后前后端版本 100% 同步。
func DistFS() (fs.FS, error) {
	return fs.Sub(distFS, "dist")
}
