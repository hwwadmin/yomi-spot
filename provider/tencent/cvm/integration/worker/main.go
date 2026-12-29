// Command worker 是单台真实联调使用的业务程序。配置文件由镜像宿主准备。
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/hwwadmin/yomi-spot/provider/tencent/cvm/integration/internal/smoke"
	"github.com/hwwadmin/yomi-spot/provider/tencent/guest"
	"github.com/hwwadmin/yomi-spot/worker"
)

func main() {
	data, err := os.ReadFile("/etc/yomi-smoke/worker.json")
	var c smoke.NodeConfig
	if err != nil || json.Unmarshal(data, &c) != nil {
		log.Fatal("worker binding unavailable")
	}
	key, err := os.ReadFile("/etc/yomi-smoke/release.pub")
	if err != nil {
		log.Fatal("release key unavailable")
	}
	c.PublicKey, err = hex.DecodeString(strings.TrimSpace(string(key)))
	if err != nil {
		log.Fatal("invalid release key")
	}
	g, err := guest.New(guest.Config{})
	if err != nil {
		log.Fatal("metadata binding unavailable")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err = smoke.Run(ctx, c, g); err != nil && !errors.Is(err, worker.ErrInterrupted) && ctx.Err() == nil {
		log.Fatal("smoke worker failed")
	}
}
