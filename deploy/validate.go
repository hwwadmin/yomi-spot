package deploy

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"regexp"
	"slices"
	"strings"

	"github.com/hwwadmin/yomi-spot/protocol"
)

var (
	idPattern  = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
	errInvalid = errors.New("invalid worker deployment")
)

// ValidID 只允许非鉴权的单个标识，不接受 URL、路径或命令。
func ValidID(id string) bool { return idPattern.MatchString(id) }

// Validate 核对宿主已验签的发布描述与本池所需的协议和处理类型。
func (d Deployment) Validate(versions protocol.Versions, routes []protocol.Route) error {
	a := d.Artifact
	b := a.Build
	if d.ReadyTimeout < 0 || d.MaxConsecutiveFailures < 0 || d.MaxUnavailableSlots < 0 ||
		!ValidID(b.DeploymentID) || b.Version == "" || !ValidID(b.OS) || !ValidID(b.Arch) || a.SizeBytes <= 0 ||
		!fs.ValidPath(a.ObjectKey) || a.ObjectKey == "." || strings.ContainsAny(a.ObjectKey, "\\:#?\r\n\x00") {
		return errInvalid
	}
	if _, err := hex.DecodeString(b.SHA256); err != nil || len(b.SHA256) != 2*sha256.Size {
		return errInvalid
	}
	if _, ok := a.Versions.Negotiate(versions); !ok {
		return errInvalid
	}
	for i, feature := range a.Features {
		if feature == "" || slices.Contains(a.Features[:i], feature) {
			return errInvalid
		}
	}
	for _, feature := range d.RequiredFeatures {
		if !slices.Contains(a.Features, feature) {
			return errInvalid
		}
	}
	for i, typ := range a.Types {
		if typ.Name == "" || typ.InputVersion == "" || typ.OutputVersion == "" || slices.Contains(a.Types[:i], typ) {
			return errInvalid
		}
	}
	if len(a.Types) == 0 {
		return errInvalid
	}
	for _, r := range routes {
		if !slices.Contains(a.Types, r.Type) {
			return errInvalid
		}
	}
	return nil
}

// Verify 在安装前从宿主传入的制品流校验实际长度与 SHA-256，不获取下载地址或凭据。
func (a Artifact) Verify(r io.Reader) error {
	if r == nil || a.SizeBytes <= 0 {
		return errInvalid
	}
	h := sha256.New()
	if _, err := io.CopyN(h, r, a.SizeBytes); err != nil {
		return errInvalid
	}
	var trailing [1]byte
	if n, err := io.ReadFull(r, trailing[:]); n != 0 || err != io.EOF || !strings.EqualFold(hex.EncodeToString(h.Sum(nil)), a.Build.SHA256) {
		return errInvalid
	}
	return nil
}

func (r Report) ValidAfter(old *Report) bool {
	stages := []Stage{Downloading, Verifying, Installing, Starting}
	if !ValidID(r.DeploymentID) || !slices.Contains(stages, r.Stage) || r.FailureCode != "" && !ValidID(r.FailureCode) {
		return false
	}
	return old == nil || old.Instance == r.Instance && old.DeploymentID == r.DeploymentID && old.FailureCode == "" && r.ObservedAt.After(old.ObservedAt) && slices.Index(stages, r.Stage) >= slices.Index(stages, old.Stage)
}
