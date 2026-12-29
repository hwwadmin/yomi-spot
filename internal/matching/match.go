// Package matching 定义引擎规划和任务分配共同使用的路由匹配约束。
package matching

import "github.com/hwwadmin/yomi-spot/protocol"

// MatchFunc 是 SDK 在常驻预留、领取、扩容、恢复和逐台试排时共用的纯匹配规则。
// 只匹配完整路由（含类型版本、队列、分区、资源类），按总槽位和跨路由类型限额
// 扣除已占用部分。待匹配需求已排除这些占用。共享空槽只使用一次。
// 优先最大化兼容承接量，同等可行时按需求顺序及成员顺序稳定选择。
// 输入不完整或存在冲突返回错误，不能作为零缺口。调用方按常驻、竞价等顺序分轮匹配。
type MatchFunc func(needs []protocol.RouteUsage, members []Member) (Result, error)

// Member 仅含单个成员的容量和已绑定占用，候选与在途机器不提供会话身份。
type Member struct {
	Capacity protocol.Capacity
	Occupied []protocol.RouteUsage
}

// Result 下标与成员输入一一对应，Unmatched 保留尚未满足的路由及数量。
type Result struct {
	Assigned  [][]protocol.RouteUsage
	Unmatched []protocol.RouteUsage
}
