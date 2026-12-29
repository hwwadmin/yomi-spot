package task

import "github.com/hwwadmin/yomi-spot/protocol"

// Definition 是提交端与处理端共享的任务声明。Type.Name 是稳定业务名。
// 类型参数绑定输入、输出。未指定编解码器时约定使用 JSON，原始字节可沿用底层接口。
// 仅 Type 进入路由和制品清单，编解码器始终留在本进程。
type Definition[I, O any] struct {
	Type   protocol.TaskType
	Input  Codec[I]
	Output Codec[O]
}

// Codec 是自定义编码的可选扩展，双方须以契约版本区分不兼容格式。
type Codec[T any] interface {
	Encode(T) ([]byte, error)
	Decode([]byte) (T, error)
}
