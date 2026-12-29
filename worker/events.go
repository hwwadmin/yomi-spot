package worker

import (
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// Event 只携带执行标识和 SDK 产生的状态，不包含输入、输出、令牌、路径或错误正文。
// handler_finished 的 Outcome 表示处理器结果，committed 的 Outcome 来自任务源
// 确认的尝试结果。原生任务源仅确认提交时，后者留空。
type Event struct {
	At                time.Time
	Code              string
	Worker            protocol.WorkerID
	TaskID, AttemptID string
	Attempt           int
	Outcome           task.Outcome
}

func emit(ch chan<- Event, code string, x task.Execution, out task.Outcome) {
	if ch == nil {
		return
	}
	select {
	case ch <- Event{At: time.Now(), Code: code, Worker: x.ID.Session.Worker, TaskID: x.ID.TaskID, AttemptID: x.ID.AttemptID, Attempt: x.Attempt, Outcome: out}:
	default:
	}
}
