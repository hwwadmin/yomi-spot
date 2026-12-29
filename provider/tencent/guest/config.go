package guest

import (
	"net/http"
	"time"
)

// Config 限制本机元数据访问。只用于识别实例和轮询抢占信号。
type Config struct {
	Client         HTTPClient `json:"-"` // 可选，仅借用至本次 Worker 退出。
	RequestTimeout time.Duration
}

// HTTPClient 是本机元数据请求所需的最小传输能力。宿主可注入独立客户端。
type HTTPClient interface {
	Do(*http.Request) (*http.Response, error)
}
