package deploy

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"io"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/hwwadmin/yomi-spot/protocol"
)

func TestPublishSignedManifest(t *testing.T) {
	pub, k, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	v := protocol.Versions{Min: 1, Max: 1}
	typ := protocol.TaskType{Name: "convert", InputVersion: "1", OutputVersion: "1"}
	d := Deployment{Artifact: Artifact{Build: protocol.Build{DeploymentID: "release-a", Version: "1", OS: runtime.GOOS, Arch: runtime.GOARCH}, Versions: v, Types: []protocol.TaskType{typ}}}
	data := []byte("payload")
	var keys []string
	objects := map[string][]byte{}
	upload := func(ctx context.Context, key string, reader io.Reader) error {
		keys = append(keys, key)
		b, err := io.ReadAll(reader)
		objects[key] = b
		return err
	}
	file := bytes.NewReader(data)
	_, _ = file.Seek(2, io.SeekStart)
	signed, err := Publish(t.Context(), d, file, k, upload)
	if err != nil || !slices.Equal(keys, []string{"release-a/worker", "release-a.sig", "release-a.json"}) {
		t.Fatal(err, keys)
	}
	if d.Artifact.Build.SHA256 != "" || signed.Artifact.SizeBytes != int64(len(data)) || signed.Artifact.Verify(bytes.NewReader(objects[signed.Artifact.ObjectKey])) != nil {
		t.Fatal(signed)
	}
	a, err := verifyManifest(objects[keys[2]], objects[keys[1]], InstallConfig{DeploymentID: "release-a", PublicKey: pub, Versions: v, Routes: []protocol.Route{{Type: typ}}})
	if err != nil || a.Build != signed.Artifact.Build {
		t.Fatal(a, err)
	}
	for _, change := range []func(*Deployment){
		func(d *Deployment) { d.Artifact.SizeBytes++ },
		func(d *Deployment) { d.Artifact.Build.SHA256 = strings.Repeat("0", 64) },
		func(d *Deployment) { d.Artifact.ObjectKey = "release-a.sig" },
		func(d *Deployment) { d.Artifact.Types = nil },
		func(d *Deployment) { d.Artifact.Build.DeploymentID = "../invalid" },
	} {
		bad := signed
		change(&bad)
		if _, err = Publish(t.Context(), bad, bytes.NewReader(data), k, upload); err == nil || len(keys) != 3 {
			t.Fatal(bad, keys)
		}
	}
}

func TestPublishStopsBeforeManifest(t *testing.T) {
	_, k, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	d := Deployment{Artifact: Artifact{Build: protocol.Build{DeploymentID: "release", OS: "linux", Arch: "amd64", Version: "v1"}, Versions: protocol.Versions{Min: 1, Max: 1}, Types: []protocol.TaskType{{Name: "task", InputVersion: "1", OutputVersion: "1"}}}}
	for _, tc := range []string{"partial", "changed", "error", "cancel"} {
		t.Run(tc, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			b := []byte("payload")
			_, err := Publish(ctx, d, bytes.NewReader(b), k, func(ctx context.Context, name string, r io.Reader) error {
				if strings.HasSuffix(name, ".json") {
					t.Fatal("published incomplete release")
				}
				switch tc {
				case "partial":
					return nil
				case "changed":
					b[0]++
				case "error":
					if strings.HasSuffix(name, ".sig") {
						return errors.New("private address")
					}
				case "cancel":
					cancel()
				}
				_, err := io.Copy(io.Discard, r)
				return err
			})
			if err == nil || strings.Contains(err.Error(), "private address") || tc == "cancel" && !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		})
	}
}
