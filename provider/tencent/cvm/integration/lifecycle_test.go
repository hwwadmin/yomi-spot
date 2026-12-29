package integration

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"maps"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/deploy"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/provider/tencent/cvm"
	"github.com/hwwadmin/yomi-spot/provider/tencent/cvm/integration/internal/smoke"
	"github.com/hwwadmin/yomi-spot/provider/tencent/guest"
	"github.com/hwwadmin/yomi-spot/state"
)

const instance = "ins-offline"

type platform struct {
	mu                         sync.Mutex
	created                    chan string
	tags                       map[string]string
	creates, terminates, polls int
}

func (p *platform) RunInstances(_ context.Context, r cvm.RunRequest) (cvm.RunResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.creates++
	if p.creates != 1 || r.DryRun || r.ClientToken == "" {
		return cvm.RunResponse{}, errors.New("unexpected purchase")
	}
	p.tags = maps.Clone(r.OwnerTags)
	p.created <- r.DeploymentID
	return cvm.RunResponse{RequestID: "purchase", InstanceIDs: []string{instance}}, nil
}

func (p *platform) DescribeInstances(_ context.Context, r cvm.DescribeRequest) (cvm.DescribeResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	result := cvm.DescribeResponse{RequestID: "list"}
	if p.tags == nil {
		return result, nil
	}
	for k, v := range r.OwnerTags {
		if p.tags[k] != v {
			return result, nil
		}
	}
	phase := "RUNNING"
	if p.terminates > 0 {
		p.polls++
		phase = "TERMINATING"
		if p.polls > 1 {
			phase = "TERMINATED"
		}
	}
	result.Total = 1
	result.Instances = []cvm.Instance{{ID: instance, ChargeType: "SPOTPAID", OwnerTags: maps.Clone(p.tags), State: phase}}
	return result, nil
}

func (p *platform) TerminateInstances(_ context.Context, r cvm.TerminateRequest) (cvm.TerminateResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.terminates++
	if r.InstanceID != instance {
		return cvm.TerminateResponse{}, errors.New("wrong instance")
	}
	return cvm.TerminateResponse{RequestID: "terminate"}, nil
}

// 使用临时测试 CA，服务端证书绑定回环地址，客户端证书绑定实例。
func bindings(t *testing.T, dir string) (hostTLS, smoke.NodeConfig) {
	t.Helper()
	save := func(name, kind string, der []byte) string {
		path := filepath.Join(dir, name)
		must(t, os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0600))
		return path
	}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	must(t, err)
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "smoke CA"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	must(t, err)
	trust := save("ca.pem", "CERTIFICATE", der)
	leaf := func(name string, n int64, usage x509.ExtKeyUsage) (string, string) {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		must(t, err)
		spec := &x509.Certificate{SerialNumber: big.NewInt(n), NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage}}
		if usage == x509.ExtKeyUsageServerAuth {
			spec.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
		} else {
			spec.DNSNames = []string{instance}
		}
		cert, err := x509.CreateCertificate(rand.Reader, spec, ca, pub, key)
		must(t, err)
		data, err := x509.MarshalPKCS8PrivateKey(priv)
		must(t, err)
		return save(name+".pem", "CERTIFICATE", cert), save(name+".key", "PRIVATE KEY", data)
	}
	server := hostTLS{Listen: "127.0.0.1:0", CA: trust}
	server.Cert, server.Key = leaf("server", 2, x509.ExtKeyUsageServerAuth)
	node := smoke.NodeConfig{CA: trust}
	node.Cert, node.Key = leaf("client", 3, x509.ExtKeyUsageClientAuth)
	return server, node
}

func TestOfflineSingleSpot(t *testing.T) {
	src, dest := t.TempDir(), filepath.Join(t.TempDir(), "release")
	server, node := bindings(t, t.TempDir())
	scope := provider.Scope{Provider: cvm.Name, Account: "12345", Region: "ap-shanghai"}
	h := newHost(scope)
	node.Controller = startHost(t, server, h)
	exe, err := os.Executable()
	must(t, err)
	data, err := os.ReadFile(exe)
	must(t, err)
	const id = "square-v1"
	d := deploy.Deployment{Artifact: deploy.Artifact{
		Build:     protocol.Build{DeploymentID: id, Version: "1", OS: runtime.GOOS, Arch: runtime.GOARCH},
		ObjectKey: "worker-bin", Versions: protocol.Versions{Min: 1, Max: 1}, Types: []protocol.TaskType{smoke.Def.Type},
	}}
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	must(t, err)
	node.PublicKey = pub
	config, err := json.Marshal(node)
	must(t, err)
	d, err = deploy.Publish(t.Context(), d, bytes.NewReader(data), key, func(ctx context.Context, name string, r io.Reader) error {
		body, err := io.ReadAll(r)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(src, name), body, 0600)
	})
	must(t, err)
	sig, err := os.ReadFile(filepath.Join(src, id+".sig"))
	must(t, err)
	write := func(name string, b []byte) { must(t, os.WriteFile(filepath.Join(src, name), b, 0600)) }
	write(id+".sig", ed25519.Sign(key, []byte("wrong manifest")))
	if smoke.Install(src, dest, id, pub) == nil {
		t.Fatal("accepted forged release")
	}
	write(id+".sig", sig)
	data[0] ^= 1
	write("worker-bin", data)
	if smoke.Install(src, dest, id, pub) == nil {
		t.Fatal("installed corrupted binary")
	}
	if _, err = os.Stat(filepath.Join(dest, smoke.Executable())); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("invalid binary published")
	}
	data[0] ^= 1
	write("worker-bin", data)

	cloud, candidate, adapter := offlinePlatform(t, scope)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	defer func() { cancel(); <-done }()
	go func() {
		defer close(done)
		select {
		case <-ctx.Done():
			return
		case release := <-cloud.created:
			root, err := os.OpenRoot(src)
			if err != nil {
				t.Error(err)
				return
			}
			defer root.Close()
			err = deploy.Bootstrap(ctx, deploy.BootstrapConfig{
				InstallConfig: deploy.InstallConfig{DeploymentID: release, PublicKey: pub, Versions: d.Artifact.Versions, Routes: []protocol.Route{smoke.Route}},
				Dest:          dest,
				Open: func(ctx context.Context, key string) (io.ReadCloser, error) {
					return root.Open(filepath.FromSlash(key))
				},
				Start: func(ctx context.Context, exe string) error {
					cmd := exec.CommandContext(ctx, exe, "-test.run=^TestSmokeWorkerChild$", "-test.count=1")
					cmd.Env = []string{"YOMI_TEST_CHILD=" + string(config)}
					out, err := cmd.CombinedOutput()
					if err != nil {
						t.Errorf("worker: %v %s", err, out)
					}
					return err
				},
			})
			if err != nil {
				t.Errorf("bootstrap: %v", err)
			}
		}
	}()
	exercise(t, h, adapter, candidate, d, false)
	select {
	case <-done:
	case <-time.After(6 * time.Second):
		t.Fatal("worker did not exit")
	}
	if cloud.creates != 1 || cloud.terminates != 1 || cloud.polls < 2 {
		t.Fatalf("creates=%d terminates=%d polls=%d", cloud.creates, cloud.terminates, cloud.polls)
	}
}

func offlinePlatform(t *testing.T, scope provider.Scope) (*platform, provider.Candidate, *cvm.Adapter) {
	t.Helper()
	cloud := &platform{created: make(chan string, 1)}
	candidate := provider.Candidate{Key: "small", MachineType: "S5.MEDIUM2", Zone: "ap-shanghai-1", Slots: 1, OS: runtime.GOOS, Arch: runtime.GOARCH, Bid: provider.Bid{Mode: provider.PlatformDefault}}
	adapter, err := cvm.New(scope, cvm.Config{Client: cloud, Templates: map[string]cvm.Template{"small": {VPCID: "vpc-1", SubnetID: "subnet-1", ImageID: "img-1", SecurityGroupIDs: []string{"sg-1"}, SystemDiskType: "CLOUD_SSD", SystemDiskGiB: 50, InstanceRole: "downloader"}}})
	must(t, err)

	return cloud, candidate, adapter
}

// 创建已生效，调用方尚未取得实例 ID 就退出。善后按原操作找回实例。
func TestCleanupAfterLostCreateResponse(t *testing.T) {
	scope := provider.Scope{Provider: cvm.Name, Account: "12345", Region: "ap-shanghai"}
	cloud, candidate, adapter := offlinePlatform(t, scope)
	owner := provider.Owner{Pool: smoke.Pool, NodeID: "node", CreateOperationID: "lost"}
	_, err := adapter.Create(t.Context(), provider.CreateRequest{Scope: scope, Owner: owner, Candidate: candidate, IdempotencyKey: "token", DeploymentID: "square-v1"})
	must(t, err)
	snap := state.Snapshot{Pool: smoke.Pool, Nodes: []state.Node{{Owner: owner, Scope: scope, Phase: state.Creating}}}
	cleanup(t, adapter, snap, 30*time.Millisecond)
	if cloud.creates != 1 || cloud.terminates != 1 || cloud.polls < 2 {
		t.Fatal("incomplete cleanup")
	}
}

type metadata struct{}

func (metadata) Do(r *http.Request) (*http.Response, error) {
	status := http.StatusOK
	var body string
	switch strings.TrimPrefix(r.URL.Path, "/latest/meta-data/") {
	case "/latest/user-data":
		body = "square-v1"
	case "instance-id":
		body = instance
	case "placement/region":
		body = "ap-shanghai"
	case "app-id":
		body = "12345"
	case "spot/termination-time":
		status = http.StatusNotFound
	default:
		return nil, errors.New("unknown metadata")
	}
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
}

// 相同的测试可执行文件在独立进程中只运行测试业务入口。
func TestSmokeWorkerChild(t *testing.T) {
	raw := os.Getenv("YOMI_TEST_CHILD")
	if raw == "" {
		return
	}
	var cfg smoke.NodeConfig
	must(t, json.Unmarshal([]byte(raw), &cfg))
	g, err := guest.New(guest.Config{Client: metadata{}})
	must(t, err)
	must(t, smoke.Run(t.Context(), cfg, g))
}
