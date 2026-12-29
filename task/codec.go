package task

import (
	"encoding/json"
	"errors"
)

// Encode 和 Decode 在未指定自定义格式时使用 JSON。
func Encode[T any](codec Codec[T], value T) ([]byte, error) {
	if codec != nil {
		return codec.Encode(value)
	}
	return json.Marshal(value)
}

func Decode[T any](codec Codec[T], data []byte) (T, error) {
	if codec != nil {
		return codec.Decode(data)
	}
	var v T
	err := json.Unmarshal(data, &v)
	return v, err
}

// SchedulerFor 只收集实际实现的控制能力，重试安排由队列显式声明。
func SchedulerFor(src Scoped) (Scheduler, error) {
	if src == nil || src.Scope() == "" {
		return Scheduler{}, errors.New("missing task source scope")
	}
	var s Scheduler
	s.Demand, _ = src.(DemandSource)
	s.Admission, _ = src.(Admission)
	s.Occupancy, _ = src.(OccupancyReader)
	s.Maintenance, _ = src.(Maintainer)
	s.Recovery, _ = src.(Recovery)
	s.Compatibility, _ = src.(CompatibilityReader)
	return s, nil
}
