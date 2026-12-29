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

func readFile(f io.ReadCloser, limit int64) ([]byte, error) {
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
	return install(dest, c, func(key string) (io.ReadCloser, error) {
		f, err := root.Open(filepath.FromSlash(key))
		if err != nil {
			return nil, err
		}
		if stat, err := f.Stat(); err != nil || !stat.Mode().IsRegular() {
			f.Close()
			return nil, errInvalid
		}
		return f, nil
	}, func(Stage) {})
}

func install(dest string, c InstallConfig, open func(string) (io.ReadCloser, error), stage func(Stage)) error {
	id := c.DeploymentID
	read := func(key string, limit int64) ([]byte, error) {
		r, err := open(key)
		if err != nil {
			return nil, err
		}
		return readFile(r, limit)
	}
	stage(Downloading)
	raw, err := read(id+".json", 1<<20)
	if err != nil {
		return err
	}
	sig, err := read(id+".sig", ed25519.SignatureSize)
	stage(Verifying)
	if err != nil {
		return errInvalid
	}
	a, err := verifyManifest(raw, sig, c)
	if err != nil {
		return err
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
		manifestFile, err := existing.Open("release.json")
		if err != nil {
			return err
		}
		manifest, err := readFile(manifestFile, 1<<20)
		if err != nil || !bytes.Equal(raw, manifest) {
			return errInvalid
		}
		f, err := existing.Open(Executable())
		if err != nil {
			return err
		}
		defer f.Close()
		if err := a.Verify(f); err != nil {
			return err
		}
		// 旧版本只保存清单。只有核对原清单和程序后才补齐签名，不替换已有签名。
		existingSig, err := existing.Open("release.sig")
		if os.IsNotExist(err) {
			out, err := existing.OpenFile("release.sig", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0444)
			if err != nil {
				return err
			}
			_, err = out.Write(sig)
			if closeErr := out.Close(); err == nil {
				err = closeErr
			}
			return err
		}
		if err != nil {
			return err
		}
		b, err := readFile(existingSig, ed25519.SignatureSize)
		if err != nil || !bytes.Equal(sig, b) {
			return errInvalid
		}
		return nil
	} else if !os.IsNotExist(err) {
		return err
	}
	in, err := open(a.ObjectKey)
	if err != nil {
		return err
	}
	defer in.Close()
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
	stage(Installing)
	if err = file.Chmod(0555); err != nil {
		return err
	}
	if err = file.Close(); err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(dir, "release.json"), raw, 0444); err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(dir, "release.sig"), sig, 0444); err != nil {
		return err
	}
	if err = os.Chmod(dir, 0755); err != nil {
		return err
	}
	return os.Rename(dir, dest)
}

func verifyManifest(raw, sig []byte, c InstallConfig) (Artifact, error) {
	if len(c.PublicKey) != ed25519.PublicKeySize || !ed25519.Verify(c.PublicKey, raw, sig) {
		return Artifact{}, errInvalid
	}
	var d Deployment
	if json.Unmarshal(raw, &d) != nil || d.Validate(c.Versions, c.Routes) != nil {
		return Artifact{}, errInvalid
	}
	a := d.Artifact
	if a.Build.DeploymentID != c.DeploymentID || a.Build.OS != runtime.GOOS || a.Build.Arch != runtime.GOARCH {
		return Artifact{}, errInvalid
	}
	return a, nil
}

// InstalledArtifact 用独立注入的发布公钥复核已安装的程序及清单。
// executable 为宿主传入的实际程序路径。返回的 Build、Features 可直接用于 Worker 注册。
func InstalledArtifact(executable string, c InstallConfig) (Artifact, error) {
	path, err := filepath.EvalSymlinks(executable)
	if err != nil || filepath.Base(path) != Executable() {
		return Artifact{}, errInvalid
	}
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return Artifact{}, errInvalid
	}
	defer root.Close()
	read := func(name string, n int64) ([]byte, error) {
		f, err := root.Open(name)
		if err != nil {
			return nil, errInvalid
		}
		return readFile(f, n)
	}
	raw, err := read("release.json", 1<<20)
	if err != nil {
		return Artifact{}, errInvalid
	}
	sig, err := read("release.sig", ed25519.SignatureSize)
	if err != nil {
		return Artifact{}, errInvalid
	}
	a, err := verifyManifest(raw, sig, c)
	if err != nil {
		return Artifact{}, err
	}
	f, err := root.Open(Executable())
	if err != nil {
		return Artifact{}, errInvalid
	}
	defer f.Close()
	if err = a.Verify(f); err != nil {
		return Artifact{}, err
	}
	return a, nil
}
