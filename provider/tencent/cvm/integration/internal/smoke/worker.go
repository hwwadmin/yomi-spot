package smoke

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/hwwadmin/yomi-spot/deploy"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

// NodeConfig 由联调镜像提供，客户端证书按实例签发。没有云资源操作凭据。
type NodeConfig struct{ Controller, CA, Cert, Key string }

type remote struct {
	url    string
	client *http.Client
}

func (c remote) post(ctx context.Context, path string, input, output any) error {
	data, err := json.Marshal(input)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url+path, bytes.NewReader(data))
	if err != nil {
		return err
	}
	res, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return errors.New("smoke call rejected")
	}
	return json.NewDecoder(res.Body).Decode(output)
}
func (c remote) Register(ctx context.Context, r protocol.Registration) (v protocol.Registered, err error) {
	err = c.post(ctx, "/register", r, &v)
	return
}
func (c remote) Heartbeat(ctx context.Context, h protocol.Heartbeat) (v protocol.Command, err error) {
	err = c.post(ctx, "/heartbeat", h, &v)
	return
}
func (c remote) Leave(ctx context.Context, d protocol.Departure) error {
	return c.post(ctx, "/leave", d, new(bool))
}
func (c remote) Capabilities() protocol.ClaimCapabilities {
	return protocol.ClaimCapabilities{Scope: Ref.Scope, Modes: []protocol.ClaimMode{protocol.SingleSource}}
}
func (c remote) Claim(ctx context.Context, r task.ClaimRequest) (v task.ClaimResult, err error) {
	err = c.post(ctx, "/claim", r, &v)
	return
}
func (c remote) Commit(ctx context.Context, r task.Completion) (v task.Decision, err error) {
	err = c.post(ctx, "/commit", r, &v)
	return
}
func (c remote) Release(ctx context.Context, r task.Execution) (v task.Decision, err error) {
	err = c.post(ctx, "/release", r, &v)
	return
}

// Run 装配真实 Worker 骨架。控制和任务端点仅用于这次联调。
func Run(ctx context.Context, c NodeConfig, g worker.Guest) error {
	path, err := os.Executable()
	if err != nil {
		return err
	}
	path, err = filepath.EvalSymlinks(path)
	if err != nil {
		return err
	}
	manifest, err := os.ReadFile(filepath.Join(filepath.Dir(path), "release.json"))
	if err != nil {
		return err
	}
	var d deploy.Deployment
	if json.Unmarshal(manifest, &d) != nil {
		return errRelease
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	err = d.Artifact.Verify(f)
	f.Close()
	if err != nil {
		return err
	}
	ca, err := os.ReadFile(c.CA)
	if err != nil {
		return err
	}
	roots := x509.NewCertPool()
	u, err := url.Parse(c.Controller)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || !roots.AppendCertsFromPEM(ca) {
		return errors.New("invalid smoke endpoint")
	}
	cert, err := tls.LoadX509KeyPair(c.Cert, c.Key)
	if err != nil {
		return err
	}
	httpClient := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots, Certificates: []tls.Certificate{cert}}},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer httpClient.CloseIdleConnections()
	api := remote{c.Controller, httpClient}
	id, err := g.Identity(ctx)
	if err != nil {
		return err
	}
	report := deploy.Report{DeploymentID: d.Artifact.Build.DeploymentID, Stage: deploy.Starting, ObservedAt: time.Now(), Instance: id}
	// 平台标签和归属建立可能略晚于操作系统启动。
	for {
		call, cancel := context.WithTimeout(ctx, 3*time.Second)
		err = api.post(call, "/starting", report, new(bool))
		cancel()
		if err == nil {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return worker.New().Run(ctx, worker.Bindings{
		Config:  worker.Config{Pool: Pool, Source: protocol.Spot, Build: d.Artifact.Build, Features: d.Artifact.Features, Timing: worker.Timing{HeartbeatInterval: 250 * time.Millisecond}},
		Control: api, Tasks: api, Guest: g,
		Module: worker.Module{Check: func(ctx context.Context) (worker.Health, error) {
			return worker.Health{Ready: ctx.Err() == nil}, ctx.Err()
		}},
		Handlers: []worker.Binding{worker.Bind(Def, func(ctx context.Context, n int) (int, error) { return n * n, ctx.Err() })},
	})
}
