// Package bootstrap 是业务镜像的启动示例。用已安装程序替换引导进程，不保留额外代理。
package bootstrap

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"github.com/hwwadmin/yomi-spot/deploy"
)

// Launch 由镜像入口传入只读制品挂载点、受信公钥、实例部署标识和允许传递的环境。
// 若制品放在远端，可以换成宿主已认证并有超时的流式下载函数。
func Launch(ctx context.Context, c deploy.BootstrapConfig, releases *os.Root, env []string) error {
	if releases == nil || !filepath.IsAbs(c.Dest) {
		return errors.New("missing release mount or absolute install path")
	}
	c.Open = func(_ context.Context, key string) (io.ReadCloser, error) {
		file, err := releases.Open(filepath.FromSlash(key))
		if err != nil {
			return nil, err
		}
		stat, err := file.Stat()
		if err != nil || !stat.Mode().IsRegular() {
			file.Close()
			return nil, errors.New("invalid release file")
		}
		return file, nil
	}
	c.Start = func(ctx context.Context, exe string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return syscall.Exec(exe, []string{exe}, env)
	}
	return deploy.Bootstrap(ctx, c)
}
