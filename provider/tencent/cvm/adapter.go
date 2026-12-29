package cvm

import (
	"context"
	"errors"
	"math/rand/v2"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/hwwadmin/yomi-spot/deploy"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"golang.org/x/time/rate"
)

const (
	Name      = "tencent"
	run       = "RunInstances"
	describe  = "DescribeInstances"
	terminate = "TerminateInstances"
)

var (
	errConfig       = errors.New("invalid Tencent CVM binding")
	errAPI          = errors.New("CVM operation unconfirmed")
	errOwnership    = errors.New("CVM ownership unverified")
	accountPattern  = regexp.MustCompile("^[0-9]+$")
	instancePattern = regexp.MustCompile("^ins-[a-zA-Z0-9]+$")
	pricePattern    = regexp.MustCompile("^[0-9]+([.][0-9]+)?$")
	tokenPattern    = regexp.MustCompile("^[!-~]{1,64}$")
)

type Adapter struct {
	scope            provider.Scope
	client           Client
	expires          time.Time
	templates        map[string]Template
	timeout, backoff time.Duration
	attempts         int
	limits           map[string]*rate.Limiter
}

var _ provider.Provider = (*Adapter)(nil)
var _ provider.Preflight = (*Adapter)(nil)

type limitKey struct{ account, region, api string }

var limitMu sync.Mutex
var shared = map[limitKey]*rate.Limiter{}

// 同账号、地域、API 共用额度。多个池声明不同限制时使用较小值。
func limiter(s provider.Scope, action string, l RateLimit) *rate.Limiter {
	if l.RequestsPerSecond == 0 {
		l.RequestsPerSecond = 10
	}
	if l.Burst == 0 {
		l.Burst = 5
	}
	key := limitKey{s.Account, s.Region, action}
	limitMu.Lock()
	defer limitMu.Unlock()
	per := rate.Limit(l.RequestsPerSecond)
	existing := shared[key]
	if existing == nil {
		existing = rate.NewLimiter(per, l.Burst)
		shared[key] = existing
	} else {
		if per < existing.Limit() {
			existing.SetLimit(per)
		}
		if l.Burst < existing.Burst() {
			existing.SetBurst(l.Burst)
		}
	}
	return existing
}

// New 绑定单一腾讯云 AppID 和地域。认证客户端由宿主确保属于该账号和地域。
func New(scope provider.Scope, c Config) (*Adapter, error) {
	p := c.Requests
	if scope.Provider != Name || !accountPattern.MatchString(scope.Account) || !deploy.ValidID(scope.Region) ||
		(c.Client == nil) == (c.Credentials == nil) || len(c.Templates) == 0 ||
		p.RequestTimeout < 0 || p.MaxBackoff < 0 || p.MaxAttempts < 0 {
		return nil, errConfig
	}
	if p.RequestTimeout == 0 {
		p.RequestTimeout = 5 * time.Second
	}
	if p.MaxAttempts == 0 {
		p.MaxAttempts = 3
	}
	if p.MaxBackoff == 0 {
		p.MaxBackoff = time.Second
	}
	a := &Adapter{scope: scope, client: c.Client, templates: map[string]Template{}, timeout: p.RequestTimeout, attempts: p.MaxAttempts, backoff: p.MaxBackoff, limits: map[string]*rate.Limiter{}}
	for action, l := range p.Limits {
		if action != describe && action != run && action != terminate || l.RequestsPerSecond < 0 || l.Burst < 0 {
			return nil, errConfig
		}
	}
	for key, t := range c.Templates {
		if key == "" || t.VPCID == "" || t.SubnetID == "" || t.ImageID == "" || t.SystemDiskType == "" || t.SystemDiskGiB <= 0 || t.InstanceRole == "" || len(t.SecurityGroupIDs) == 0 || slices.Contains(t.SecurityGroupIDs, "") {
			return nil, errConfig
		}
		t.SecurityGroupIDs = slices.Clone(t.SecurityGroupIDs)
		a.templates[key] = t
	}
	if c.Credentials != nil {
		cred := *c.Credentials
		if cred.SecretID == "" || cred.SecretKey == "" || (cred.Token == "") != cred.ExpiresAt.IsZero() || !cred.ExpiresAt.IsZero() && !time.Now().Before(cred.ExpiresAt) {
			return nil, errConfig
		}
		client, err := newSDK(scope.Region, cred)
		if err != nil {
			return nil, err
		}
		a.client, a.expires = client, cred.ExpiresAt
	}
	for _, action := range []string{run, describe, terminate} {
		a.limits[action] = limiter(scope, action, p.Limits[action])
	}
	return a, nil
}

// ValidateLaunch 与创建时使用相同的标签和部署标识约束。不会调用云 API。
func (a *Adapter) ValidateLaunch(p protocol.Pool, id string) error {
	if !deploy.ValidID(p.Namespace) || !deploy.ValidID(p.Name) || !deploy.ValidID(id) || !a.expires.IsZero() && !time.Now().Before(a.expires) {
		return errConfig
	}
	return nil
}

func (a *Adapter) Validate(p provider.Profile) error {
	if p.Scope != a.scope || len(p.Candidates) == 0 {
		return errConfig
	}
	seen := map[string]bool{}
	for _, c := range p.Candidates {
		if _, ok := a.templates[c.Key]; !ok || seen[c.Key] || c.Slots <= 0 || c.MachineType == "" || !strings.HasPrefix(c.Zone, a.scope.Region+"-") {
			return errConfig
		}
		seen[c.Key] = true
		switch c.Bid.Mode {
		case provider.PlatformDefault:
			if c.Bid.MaxPrice != "" || c.Bid.Currency != "" {
				return errConfig
			}
		case provider.PriceCeiling:
			if c.Bid.Currency != "CNY" || !pricePattern.MatchString(c.Bid.MaxPrice) || strings.Trim(c.Bid.MaxPrice, "0.") == "" {
				return errConfig
			}
		default:
			return errConfig
		}
	}
	return nil
}

func classify(err error) (out provider.Result) {
	out.Status, out.Failure = provider.Uncertain, provider.Temporary
	var api APIError
	if !errors.As(err, &api) {
		return
	}
	out.RequestID = api.RequestID()
	code := api.Code()
	prefix, _, _ := strings.Cut(code, ".")
	switch {
	case code == "ResourceInsufficient.AvailabilityZoneSoldOut" || code == "ResourceInsufficient.SpecifiedInstanceType" || code == "ResourcesSoldOut.SpecifiedInstanceType" || code == "InvalidParameterValue.InsufficientOffering":
		out.Failure = provider.NoCapacity
	case prefix == "RequestLimitExceeded" || prefix == "RequestLimitExceededGlobalRegion":
		out.Failure = provider.RateLimited
	case prefix == "AuthFailure" || prefix == "UnauthorizedOperation" || prefix == "OperationDenied":
		out.Failure = provider.AccessDenied
	case prefix == "InvalidAccount" || prefix == "AccountBalanceNotEnough" || code == "InvalidParameterValue.InsufficientPrice":
		out.Failure = provider.BillingDenied
	case prefix == "LimitExceeded" || prefix == "InstancesQuotaLimitExceeded" || prefix == "ResourceInsufficient" || strings.Contains(prefix, "QuotaLimitExceeded"):
		out.Failure = provider.QuotaExceeded
	case strings.HasPrefix(prefix, "Invalid") || prefix == "MissingParameter" || prefix == "UnsupportedOperation":
		out.Failure = provider.InvalidParameters
	default:
		return
	}
	out.Status = provider.Rejected
	return
}

// 只读请求和明确被限流的请求可重试。写入结果未知时交给引擎按原操作查证。
func (a *Adapter) call(ctx context.Context, action string, fn func(context.Context) error) (provider.Result, error) {
	delay := min(50*time.Millisecond, a.backoff)
	for i := 1; ; i++ {
		now := time.Now()
		deadline := now.Add(a.timeout)
		if !a.expires.IsZero() && a.expires.Before(deadline) {
			if !now.Before(a.expires) {
				return provider.Result{Status: provider.Rejected, Failure: provider.AccessDenied}, errConfig
			}
			deadline = a.expires
		}
		call, cancel := context.WithDeadline(ctx, deadline)
		if err := a.limits[action].Wait(call); err != nil || call.Err() != nil {
			// 请求还没有发到平台，不能将本地限流误判为创建结果未知。
			cancel()
			return provider.Result{Status: provider.Rejected, Failure: provider.RateLimited}, errAPI
		}
		err := fn(call)
		cancel()
		if err == nil {
			return provider.Result{}, nil
		}
		res := classify(err)
		if i >= a.attempts || ctx.Err() != nil || res.Failure != provider.RateLimited && (action != describe || res.Failure != provider.Temporary) {
			return res, errAPI
		}
		select {
		case <-ctx.Done():
			return res, ctx.Err()
		case <-time.After(time.Duration(rand.Int64N(int64(delay)))):
		}
		delay += min(delay, a.backoff-delay)
	}
}

func validOwner(o provider.Owner) bool {
	return deploy.ValidID(o.Pool.Namespace) && deploy.ValidID(o.Pool.Name) && deploy.ValidID(o.NodeID) && deploy.ValidID(o.CreateOperationID)
}
func poolTags(p protocol.Pool) map[string]string {
	return map[string]string{"yomi-managed": "spot", "yomi-namespace": p.Namespace, "yomi-pool": p.Name}
}
func ownerTags(o provider.Owner) map[string]string {
	tags := poolTags(o.Pool)
	tags["yomi-node"], tags["yomi-create"] = o.NodeID, o.CreateOperationID
	return tags
}

func (a *Adapter) Check(ctx context.Context, r provider.CreateRequest) (provider.Result, error) {
	return a.launch(ctx, r, true)
}
func (a *Adapter) Create(ctx context.Context, r provider.CreateRequest) (provider.Result, error) {
	return a.launch(ctx, r, false)
}
func (a *Adapter) launch(ctx context.Context, r provider.CreateRequest, dry bool) (provider.Result, error) {
	c := r.Candidate
	if !validOwner(r.Owner) || !deploy.ValidID(r.DeploymentID) || !tokenPattern.MatchString(r.IdempotencyKey) || a.Validate(provider.Profile{Scope: r.Scope, Candidates: []provider.Candidate{c}}) != nil {
		return provider.Result{Status: provider.Rejected, Failure: provider.InvalidParameters}, errConfig
	}
	template := a.templates[c.Key]
	template.SecurityGroupIDs = slices.Clone(template.SecurityGroupIDs)
	req := RunRequest{Region: r.Scope.Region, Zone: c.Zone, InstanceType: c.MachineType, Template: template, ClientToken: r.IdempotencyKey, OwnerTags: ownerTags(r.Owner), DeploymentID: r.DeploymentID, DryRun: dry}
	if c.Bid.Mode == provider.PriceCeiling {
		req.MaxPrice = &c.Bid.MaxPrice
	}
	var reply RunResponse
	result, err := a.call(ctx, run, func(call context.Context) error {
		var err error
		reply, err = a.client.RunInstances(call, req)
		return err
	})
	if err != nil {
		return result, err
	}
	if dry && len(reply.InstanceIDs) == 0 && reply.RequestID != "" {
		return provider.Result{Status: provider.Confirmed, RequestID: reply.RequestID}, nil
	}
	if dry || len(reply.InstanceIDs) != 1 || !instancePattern.MatchString(reply.InstanceIDs[0]) {
		return provider.Result{Status: provider.Uncertain, RequestID: reply.RequestID}, errAPI
	}
	id := a.id(reply.InstanceIDs[0])
	return provider.Result{Status: provider.Accepted, RequestID: reply.RequestID, Instance: &id}, nil
}

func (a *Adapter) id(id string) protocol.InstanceID {
	return protocol.InstanceID{Provider: Name, Account: a.scope.Account, Region: a.scope.Region, ID: id}
}
