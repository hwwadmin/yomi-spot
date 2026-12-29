package deploy

import (
	"context"
	"crypto/ed25519"
	"errors"
	"io"
	"path/filepath"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// BootstrapConfig 由节点宿主注入。Open 用宿主的认证通道按对象键获取流，
// SDK 负责关闭流。Start 接收已校验的绝对路径，启动方式、重复启动保护由宿主决定。
type BootstrapConfig struct {
	InstallConfig
	Dest     string
	Open     func(context.Context, string) (io.ReadCloser, error)
	Start    func(context.Context, string) error
	Instance protocol.InstanceID
	Report   func(context.Context, Report) error // 可选，可直接绑定 controlhttp.Client.ReportDeployment。
}

// Bootstrap 执行一次引导。只下载已验签清单指定的程序，先校验再原子发布。
// 进度尽力报告，不因回执丢失重启程序。错误不回显下载地址、命令或认证信息。
func Bootstrap(ctx context.Context, b BootstrapConfig) error {
	if !ValidID(b.DeploymentID) || len(b.PublicKey) != ed25519.PublicKeySize || b.Dest == "" || b.Open == nil || b.Start == nil || b.Report != nil && b.Instance.ID == "" {
		return errInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	dest, err := filepath.Abs(b.Dest)
	if err != nil {
		return errInvalid
	}
	report := Report{DeploymentID: b.DeploymentID, Instance: b.Instance}
	send := func(stage Stage, code string) {
		if b.Report == nil {
			return
		}
		report.Stage, report.FailureCode, report.ObservedAt = stage, code, time.Now()
		_ = b.Report(ctx, report)
	}
	open := func(key string) (io.ReadCloser, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		r, err := b.Open(ctx, key)
		if err != nil || r == nil {
			return nil, errInvalid
		}
		return r, nil
	}
	if err := install(dest, b.InstallConfig, open, func(s Stage) { send(s, "") }); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		send(report.Stage, "install_failed")
		return errors.New("worker installation failed")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	send(Starting, "")
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := b.Start(ctx, filepath.Join(dest, Executable())); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		send(Starting, "start_failed")
		return errors.New("worker startup failed")
	}
	return nil
}
