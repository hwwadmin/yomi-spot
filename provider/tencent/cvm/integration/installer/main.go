// Command installer 安装联调镜像预先挂载的私有 COS 目录中的单个签名制品。
package main

import (
	"context"
	"encoding/hex"
	"log"
	"os"
	"strings"

	"github.com/hwwadmin/yomi-spot/provider/tencent/cvm/integration/internal/smoke"
	"github.com/hwwadmin/yomi-spot/provider/tencent/guest"
)

func main() {
	g, err := guest.New(guest.Config{})
	if err != nil {
		log.Fatal("metadata unavailable")
	}
	if n, err := g.Interruption(context.Background()); err != nil {
		log.Fatal("interruption check failed")
	} else if n != nil {
		os.Exit(75)
	}
	key, err := os.ReadFile("/etc/yomi-smoke/release.pub")
	if err != nil {
		log.Fatal("missing release key")
	}
	pub, err := hex.DecodeString(strings.TrimSpace(string(key)))
	if err != nil {
		log.Fatal("invalid release key")
	}
	id, err := g.DeploymentID(context.Background())
	if err != nil {
		log.Fatal("deployment ID unavailable")
	}
	if err = smoke.Install("/mnt/yomi-releases", "/opt/yomi-smoke/release", id, pub); err != nil {
		log.Fatal("release installation failed")
	}
}
