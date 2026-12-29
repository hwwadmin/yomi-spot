package bootstrap

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/hwwadmin/yomi-spot/deploy"
	"github.com/hwwadmin/yomi-spot/protocol"
)

// 用子进程验证 exec 真正替换镜像入口，且只向新程序传入允许的环境。
func TestLaunch(t *testing.T) {
	dir := os.Getenv("YOMI_SPOT_LAUNCH_TEST_DIR")
	versions := protocol.Versions{Min: 1, Max: 1}
	if dir != "" {
		root, err := os.OpenRoot(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer root.Close()
		pub, err := os.ReadFile(filepath.Join(dir, "test.pub"))
		if err != nil {
			t.Fatal(err)
		}
		cfg := deploy.BootstrapConfig{InstallConfig: deploy.InstallConfig{DeploymentID: "v1", PublicKey: pub, Versions: versions}, Dest: filepath.Join(dir, "installed")}
		t.Fatal(Launch(t.Context(), cfg, root, []string{"BUILD=v1"}))
	}
	dir = t.TempDir()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	body := []byte("#!/bin/sh\ntest -z \"$YOMI_SPOT_LAUNCH_TEST_DIR\" && printf '%s' \"$BUILD\"\n")
	raw, err := json.Marshal(deploy.Deployment{Artifact: deploy.Artifact{Build: protocol.Build{DeploymentID: "v1", OS: runtime.GOOS, Arch: runtime.GOARCH, Version: "one", SHA256: fmt.Sprintf("%x", sha256.Sum256(body))}, SizeBytes: int64(len(body)), ObjectKey: "app", Versions: versions, Types: []protocol.TaskType{{Name: "export", InputVersion: "1", OutputVersion: "1"}}}})
	if err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{"test.pub": pub, "v1.json": raw, "v1.sig": ed25519.Sign(key, raw), "app": body} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestLaunch$")
	cmd.Env = append(os.Environ(), "YOMI_SPOT_LAUNCH_TEST_DIR="+dir)
	got, err := cmd.CombinedOutput()
	if err != nil || string(got) != "v1" {
		t.Fatalf("%v %q", err, got)
	}
}
