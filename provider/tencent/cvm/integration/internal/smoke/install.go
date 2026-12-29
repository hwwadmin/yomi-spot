// Package smoke 只供单台联调。这里的镜像、签名、通信与参数来源由测试宿主提供。
package smoke

import (
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"

	"github.com/hwwadmin/yomi-spot/deploy"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

var (
	Pool       = protocol.Pool{Namespace: "yomi-smoke", Name: "one"}
	Def        = task.Definition[int, int]{Type: protocol.TaskType{Name: "square", InputVersion: "1", OutputVersion: "1"}}
	Route      = protocol.Route{Type: Def.Type, Queue: "smoke"}
	Ref        = protocol.QueueRef{Pool: Pool, Scope: "smoke"}
	errRelease = errors.New("invalid smoke release")
)

func Executable() string {
	if runtime.GOOS == "windows" {
		return "worker.exe"
	}
	return "worker"
}

// Install 从镜像已挂载的只读发布目录取单个可执行文件。签名覆盖原始清单字节。
func Install(source, dest, id string, key ed25519.PublicKey) error {
	if !deploy.ValidID(id) || len(key) != ed25519.PublicKeySize {
		return errRelease
	}
	root, err := os.OpenRoot(source)
	if err != nil {
		return err
	}
	defer root.Close()
	manifest, err := root.ReadFile(id + ".json")
	if err != nil {
		return err
	}
	sig, err := root.ReadFile(id + ".sig")
	if err != nil || !ed25519.Verify(key, manifest, sig) {
		return errRelease
	}
	var d deploy.Deployment
	if json.Unmarshal(manifest, &d) != nil || d.Validate(protocol.Versions{Min: 1, Max: 1}, []protocol.Route{Route}) != nil {
		return errRelease
	}
	a := d.Artifact
	if a.Build.DeploymentID != id || a.Build.OS != runtime.GOOS || a.Build.Arch != runtime.GOARCH {
		return errRelease
	}
	in, err := root.Open(filepath.FromSlash(a.ObjectKey))
	if err != nil {
		return err
	}
	defer in.Close()
	if err = os.MkdirAll(dest, 0755); err != nil {
		return err
	}
	temp, err := os.CreateTemp(dest, ".incoming-*")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	defer temp.Close()
	if _, err = io.CopyN(temp, in, a.SizeBytes); err != nil {
		return err
	}
	if n, err := io.CopyN(io.Discard, in, 1); n != 0 || err != io.EOF {
		return errRelease
	}
	if _, err = temp.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if err = a.Verify(temp); err != nil {
		return err
	}
	if err = temp.Chmod(0555); err != nil {
		return err
	}
	if err = temp.Close(); err != nil {
		return err
	}
	if err = os.Rename(temp.Name(), filepath.Join(dest, Executable())); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dest, "release.json"), manifest, 0644)
}
