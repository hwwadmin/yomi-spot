package deploy

import (
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"runtime"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// InstallConfig 来自宿主。公钥必须独立于待安装的制品取得。
type InstallConfig struct {
	DeploymentID string
	PublicKey    ed25519.PublicKey
	Versions     protocol.Versions
	Routes       []protocol.Route
}

func Executable() string {
	if runtime.GOOS == "windows" {
		return "worker.exe"
	}
	return "worker"
}

func readFile(root *os.Root, name string, limit int64) ([]byte, error) {
	f, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || int64(len(data)) > limit {
		return nil, errInvalid
	}
	return data, nil
}

// Install 从宿主提供的只读目录安装单个签名发布。dest 是受信父目录下的独立版本目录。
// 清单与程序一起发布。已安装时只接受完全相同的清单和再次验证通过的程序。
func Install(source, dest string, c InstallConfig) error {
	id := c.DeploymentID
	if !ValidID(id) || len(c.PublicKey) != ed25519.PublicKeySize || dest == "" || source == "" {
		return errInvalid
	}
	root, err := os.OpenRoot(source)
	if err != nil {
		return err
	}
	defer root.Close()
	raw, err := readFile(root, id+".json", 1<<20)
	if err != nil {
		return err
	}
	sig, err := readFile(root, id+".sig", ed25519.SignatureSize)
	if err != nil || !ed25519.Verify(c.PublicKey, raw, sig) {
		return errInvalid
	}
	var d Deployment
	if json.Unmarshal(raw, &d) != nil || d.Validate(c.Versions, c.Routes) != nil {
		return errInvalid
	}
	a := d.Artifact
	if a.Build.DeploymentID != id || a.Build.OS != runtime.GOOS || a.Build.Arch != runtime.GOARCH {
		return errInvalid
	}
	dest = filepath.Clean(dest)
	if info, err := os.Lstat(dest); err == nil {
		if !info.IsDir() {
			return errInvalid
		}
		existing, err := os.OpenRoot(dest)
		if err != nil {
			return err
		}
		defer existing.Close()
		manifest, err := readFile(existing, "release.json", 1<<20)
		if err != nil || !bytes.Equal(raw, manifest) {
			return errInvalid
		}
		f, err := existing.Open(Executable())
		if err != nil {
			return err
		}
		defer f.Close()
		return a.Verify(f)
	} else if !os.IsNotExist(err) {
		return err
	}
	in, err := root.Open(filepath.FromSlash(a.ObjectKey))
	if err != nil {
		return err
	}
	defer in.Close()
	if stat, err := in.Stat(); err != nil || !stat.Mode().IsRegular() || stat.Size() != a.SizeBytes {
		return errInvalid
	}
	parent := filepath.Dir(dest)
	if err = os.MkdirAll(parent, 0755); err != nil {
		return err
	}
	dir, err := os.MkdirTemp(parent, ".incoming-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	file, err := os.OpenFile(filepath.Join(dir, Executable()), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer file.Close()
	if err = a.Verify(io.TeeReader(in, file)); err != nil {
		return err
	}
	if err = file.Chmod(0555); err != nil {
		return err
	}
	if err = file.Close(); err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(dir, "release.json"), raw, 0444); err != nil {
		return err
	}
	if err = os.Chmod(dir, 0755); err != nil {
		return err
	}
	return os.Rename(dir, dest)
}
