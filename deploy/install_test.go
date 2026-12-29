package deploy

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/hwwadmin/yomi-spot/protocol"
)

func TestImmutableInstall(t *testing.T) {
	src, dest := t.TempDir(), filepath.Join(t.TempDir(), "version")
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	versions := protocol.Versions{Min: 1, Max: 1}
	typ := protocol.TaskType{Name: "export", InputVersion: "1", OutputVersion: "1"}
	cfg := InstallConfig{DeploymentID: "one", PublicKey: pub, Versions: versions, Routes: []protocol.Route{{Type: typ}}}
	write := func(file string, b []byte) {
		if err := os.WriteFile(filepath.Join(src, file), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	prepare := func(body string) {
		data := []byte(body)
		manifest, err := json.Marshal(Deployment{Artifact: Artifact{Build: protocol.Build{DeploymentID: "one", Version: "1", OS: runtime.GOOS, Arch: runtime.GOARCH, SHA256: fmt.Sprintf("%x", sha256.Sum256(data))}, ObjectKey: "bin", SizeBytes: int64(len(data)), Versions: versions, Types: []protocol.TaskType{typ}}})
		if err != nil {
			t.Fatal(err)
		}
		write("one.json", manifest)
		write("one.sig", ed25519.Sign(priv, manifest))
		write("bin", data)
	}
	prepare("original")
	write("bin", []byte("corrupt!"))
	if Install(src, dest, cfg) == nil {
		t.Fatal("bad checksum")
	}
	if _, err := os.Stat(dest); !os.IsNotExist(err) {
		t.Fatal("partial publish")
	}
	prepare("original")
	for range 2 {
		if err := Install(src, dest, cfg); err != nil {
			t.Fatal(err)
		}
	}
	exe := filepath.Join(dest, Executable())
	sig := filepath.Join(dest, "release.sig")
	if err := os.Chmod(sig, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(sig); err != nil {
		t.Fatal(err)
	}
	if _, err := InstalledArtifact(exe, cfg); err == nil {
		t.Fatal("unsigned installation accepted")
	}
	if err := Install(src, dest, cfg); err != nil {
		t.Fatal(err)
	}
	if _, err := InstalledArtifact(exe, cfg); err != nil {
		t.Fatal(err)
	}
	prepare("replacement")
	if Install(src, dest, cfg) == nil {
		t.Fatal("overwrote immutable version")
	}
	got, err := os.ReadFile(filepath.Join(dest, Executable()))
	if err != nil || string(got) != "original" {
		t.Fatal(err, string(got))
	}
	if err := os.Chmod(exe, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(exe, []byte("modified"), 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := InstalledArtifact(exe, cfg); err == nil {
		t.Fatal("accepted changed program")
	}
}
