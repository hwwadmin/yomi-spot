package cvm

import (
	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/provider"
)

// Machine 将同一规格和模板放在一起声明，避免两份候选键漂移。
type Machine struct {
	Candidate provider.Candidate
	Template  Template
}

// Bind 为同构候选构建引擎绑定。认证来自调用方传入的 Config，不能同时传 Templates。
// 异构池可在返回值补充 Workloads。此操作不访问云 API。
func Bind(scope provider.Scope, cfg Config, machines ...Machine) (engine.ProviderBinding, error) {
	var b engine.ProviderBinding
	if len(cfg.Templates) != 0 || len(machines) == 0 {
		return b, errConfig
	}
	cfg.Templates = make(map[string]Template, len(machines))
	profile := provider.Profile{Scope: scope}
	for _, m := range machines {
		cfg.Templates[m.Candidate.Key] = m.Template
		profile.Candidates = append(profile.Candidates, m.Candidate)
	}
	a, err := New(scope, cfg)
	if err != nil {
		return b, err
	}
	if err = a.Validate(profile); err != nil {
		return b, err
	}
	return engine.ProviderBinding{Profile: profile, Provider: a, ValidUntil: a.expires}, nil
}
