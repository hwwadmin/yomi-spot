package deploy

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

func TestArtifactAndCompatibility(t *testing.T) {
	data := []byte("release")
	versions := protocol.Versions{Min: 1, Max: 2}
	typ := protocol.TaskType{Name: "square", InputVersion: "1", OutputVersion: "1"}
	a := Artifact{Build: protocol.Build{DeploymentID: "rev-1", Version: "1", SHA256: fmt.Sprintf("%x", sha256.Sum256(data)), OS: "linux", Arch: "amd64"}, ObjectKey: "worker/release", SizeBytes: int64(len(data)), Types: []protocol.TaskType{typ}, Versions: versions, Features: []string{"v1"}}
	d := Deployment{Artifact: a, RequiredFeatures: []string{"v1"}}
	if err := d.Validate(versions, []protocol.Route{{Type: typ}}); err != nil {
		t.Fatal(err)
	}
	if err := a.Verify(bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"releas", "releasE", "release!"} {
		if a.Verify(bytes.NewBufferString(bad)) == nil {
			t.Fatal("accepted different bytes")
		}
	}
	for _, mutate := range []func(*Deployment){
		func(v *Deployment) { v.Artifact.Build.DeploymentID = "https://secret" },
		func(v *Deployment) { v.Artifact.ObjectKey = "../old" },
		func(v *Deployment) { v.Artifact.SizeBytes = -1 },
		func(v *Deployment) { v.Artifact.Build.SHA256 = "invalid" },
		func(v *Deployment) { v.Artifact.Versions = protocol.Versions{Min: 3, Max: 3} },
		func(v *Deployment) { v.RequiredFeatures = []string{"missing"} },
		func(v *Deployment) { v.Artifact.Types = nil },
	} {
		v := d
		mutate(&v)
		if v.Validate(versions, nil) == nil {
			t.Fatal("accepted invalid release")
		}
	}
	old := Report{DeploymentID: "rev-1", Stage: Installing, ObservedAt: time.Now()}
	next := old
	next.Stage = Verifying
	next.ObservedAt = old.ObservedAt.Add(time.Second)
	if next.ValidAfter(&old) {
		t.Fatal("stage regressed")
	}
	next.Stage = Starting
	if !next.ValidAfter(&old) {
		t.Fatal("start rejected")
	}
	old.FailureCode = "checksum"
	if next.ValidAfter(&old) {
		t.Fatal("cleared failure")
	}
}
