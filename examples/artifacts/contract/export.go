// Package contract 只声明任务类型和输入输出。两端共享，不依赖处理器。
package contract

import (
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

type Result struct {
	Directory string
	Rows      int
}

var Export = task.Definition[int, Result]{Type: protocol.TaskType{Name: "export", InputVersion: "1", OutputVersion: "1"}}
