package guest

import (
	"context"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/hwwadmin/yomi-spot/deploy"
	"github.com/hwwadmin/yomi-spot/protocol"
)

const latest = "http://metadata.tencentyun.com/latest/"
const metadata = latest + "meta-data/"

// DeploymentID 仅解析 SDK 下发的单个部署标识，不向宿主返回原始 UserData。
func (g *Guest) DeploymentID(ctx context.Context) (string, error) {
	id, err := g.read(ctx, "user-data")
	if err != nil || !deploy.ValidID(id) {
		return "", errMetadata
	}
	return id, nil
}

var (
	errMetadata    = errors.New("invalid Tencent CVM metadata")
	idPattern      = regexp.MustCompile("^ins-[a-zA-Z0-9]+$")
	accountPattern = regexp.MustCompile("^[0-9]+$")
	regionPattern  = regexp.MustCompile("^[a-z][a-z0-9-]+$")
)

// Guest 每个实例独立使用，抢占信号生效后不能被迟到的空响应清除。
type Guest struct {
	client  HTTPClient
	timeout time.Duration
	mu      sync.Mutex
	notice  *protocol.Interruption
}

func New(c Config) (*Guest, error) {
	if c.RequestTimeout < 0 {
		return nil, errMetadata
	}
	if c.RequestTimeout == 0 {
		c.RequestTimeout = time.Second
	}
	if c.Client == nil {
		c.Client = &http.Client{Transport: &http.Transport{Proxy: nil}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	return &Guest{client: c.Client, timeout: c.RequestTimeout}, nil
}

func (g *Guest) read(ctx context.Context, key string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()
	url, limit := metadata+key, int64(256)
	if key == "user-data" {
		url, limit = latest+key, 128
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", errMetadata
	}
	res, err := g.client.Do(req)
	if err != nil || res == nil || res.Body == nil {
		return "", errMetadata
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusNotFound && key == "spot/termination-time" {
		return "", nil
	}
	if res.StatusCode != http.StatusOK {
		return "", errMetadata
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if err != nil || int64(len(data)) > limit || ctx.Err() != nil {
		return "", errMetadata
	}
	s := strings.TrimSpace(string(data))
	if s == "" {
		return "", errMetadata
	}
	return s, nil
}

// Identity 的 Account 使用腾讯云 AppID，控制端 scope 须采用同一口径。
func (g *Guest) Identity(ctx context.Context) (protocol.InstanceID, error) {
	var zero protocol.InstanceID
	id, err := g.read(ctx, "instance-id")
	if err != nil || !idPattern.MatchString(id) {
		return zero, errMetadata
	}
	region, err := g.read(ctx, "placement/region")
	if err != nil || !regionPattern.MatchString(region) {
		return zero, errMetadata
	}
	account, err := g.read(ctx, "app-id")
	if err != nil || !accountPattern.MatchString(account) {
		return zero, errMetadata
	}
	return protocol.InstanceID{Provider: "tencent", Account: account, Region: region, ID: id}, nil
}

func (g *Guest) Interruption(ctx context.Context) (*protocol.Interruption, error) {
	raw, err := g.read(ctx, "spot/termination-time")
	if err != nil {
		return nil, err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if raw != "" {
		deadline, err := time.ParseInLocation(time.DateTime, raw, time.FixedZone("UTC+8", 8*3600))
		if err != nil {
			return nil, errMetadata
		}
		if g.notice == nil || deadline.Before(g.notice.Deadline) {
			g.notice = &protocol.Interruption{ObservedAt: time.Now(), Deadline: deadline.UTC()}
		}
	}
	if g.notice == nil {
		return nil, nil
	}
	n := *g.notice
	return &n, nil
}
