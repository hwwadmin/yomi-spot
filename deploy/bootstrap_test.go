package deploy

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/hwwadmin/yomi-spot/protocol"
)

func TestBootstrap(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	versions := protocol.Versions{Min: 1, Max: 1}
	body := []byte("worker")
	raw, err := json.Marshal(Deployment{Artifact: Artifact{Build: protocol.Build{DeploymentID: "v1", OS: runtime.GOOS, Arch: runtime.GOARCH, Version: "one", SHA256: fmt.Sprintf("%x", sha256.Sum256(body))}, SizeBytes: int64(len(body)), ObjectKey: "app/bin", Versions: versions, Types: []protocol.TaskType{{Name: "x", InputVersion: "1", OutputVersion: "1"}}}})
	if err != nil {
		t.Fatal(err)
	}
	files := map[string][]byte{"v1.json": raw, "v1.sig": ed25519.Sign(priv, raw), "app/bin": body}
	var stages []Stage
	var failure string
	downloads, starts := 0, 0
	cfg := BootstrapConfig{InstallConfig: InstallConfig{DeploymentID: "v1", PublicKey: pub, Versions: versions}, Dest: filepath.Join(t.TempDir(), "v1"), Instance: protocol.InstanceID{ID: "node"},
		Open: func(ctx context.Context, key string) (io.ReadCloser, error) {
			if key == "app/bin" {
				downloads++
			}
			data, ok := files[key]
			if !ok {
				return nil, errors.New("secret")
			}
			return io.NopCloser(bytes.NewReader(data)), nil
		},
		Report: func(ctx context.Context, r Report) error {
			stages = append(stages, r.Stage)
			failure = r.FailureCode
			return errors.New("lost response")
		},
		Start: func(ctx context.Context, path string) error {
			got, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(got, body) {
				t.Fatal("not installed")
			}
			a, err := InstalledArtifact(path, InstallConfig{DeploymentID: "v1", PublicKey: pub, Versions: versions})
			if err != nil || a.Build.DeploymentID != "v1" {
				t.Fatal(err, a)
			}
			for _, bad := range []InstallConfig{{DeploymentID: "other", PublicKey: pub, Versions: versions}, {DeploymentID: "v1", PublicKey: make([]byte, 32), Versions: versions}, {DeploymentID: "v1", Versions: versions}} {
				if _, err := InstalledArtifact(path, bad); err == nil {
					t.Fatal("accepted unverified installation")
				}
			}
			starts++
			return nil
		}}
	files["v1.sig"][0] ^= 1
	if Bootstrap(t.Context(), cfg) == nil || starts != 0 || downloads != 0 || failure != "install_failed" {
		t.Fatal("accepted unsigned input")
	}
	files["v1.sig"][0] ^= 1
	stages = nil
	if err := Bootstrap(t.Context(), cfg); err != nil || starts != 1 || downloads != 1 || !slices.Equal(stages, []Stage{Downloading, Verifying, Installing, Starting}) {
		t.Fatal(err, stages)
	}
	cfg.Start = func(context.Context, string) error { return errors.New("secret") }
	if err := Bootstrap(t.Context(), cfg); err == nil || strings.Contains(err.Error(), "secret") || failure != "start_failed" || downloads != 1 {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if !errors.Is(Bootstrap(ctx, cfg), context.Canceled) {
		t.Fatal("ignored cancellation")
	}
}
