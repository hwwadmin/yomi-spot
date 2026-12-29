package deploy

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"strings"
)

// Publish 从文件开头计算制品长度和摘要，用宿主提供的 Ed25519 签名器签署安装清单。
// put 应同步完整读取流，按不可变对象键写入（同内容重放可接受），并响应取消。
// 先上传程序和签名，最后上传清单。只有全部成功才将返回值交给调度器。
// 每次发布使用新的 DeploymentID。宿主保留文件、签名器和存储连接的所有权。
func Publish(ctx context.Context, d Deployment, binary io.ReadSeeker, signer crypto.Signer, put func(context.Context, string, io.Reader) error) (Deployment, error) {
	var empty Deployment
	if ctx.Err() != nil {
		return empty, ctx.Err()
	}
	if binary == nil || signer == nil || put == nil {
		return empty, errInvalid
	}
	if k, ok := signer.(ed25519.PrivateKey); ok && len(k) != ed25519.PrivateKeySize {
		return empty, errInvalid
	}
	key, ok := signer.Public().(ed25519.PublicKey)
	if !ok || len(key) != ed25519.PublicKeySize {
		return empty, errInvalid
	}
	a := &d.Artifact
	id := a.Build.DeploymentID
	if a.ObjectKey == "" {
		a.ObjectKey = id + "/worker"
	}
	if a.ObjectKey == id+".json" || a.ObjectKey == id+".sig" {
		return empty, errInvalid
	}
	if _, err := binary.Seek(0, io.SeekStart); err != nil {
		return empty, errInvalid
	}
	h := sha256.New()
	n, err := io.Copy(h, binary)
	sum := hex.EncodeToString(h.Sum(nil))
	if err != nil || n <= 0 || (a.SizeBytes != 0 && a.SizeBytes != n) || (a.Build.SHA256 != "" && !strings.EqualFold(a.Build.SHA256, sum)) {
		return empty, errInvalid
	}
	a.SizeBytes, a.Build.SHA256 = n, sum
	if err = d.Validate(a.Versions, nil); err != nil {
		return empty, err
	}
	raw, err := json.Marshal(d)
	if err != nil || len(raw) > 1<<20 {
		return empty, errInvalid
	}
	if ctx.Err() != nil {
		return empty, ctx.Err()
	}
	sig, err := signer.Sign(rand.Reader, raw, crypto.Hash(0))
	if err != nil || !ed25519.Verify(key, raw, sig) {
		return empty, errors.New("worker manifest signing failed")
	}
	if _, err = binary.Seek(0, io.SeekStart); err != nil {
		return empty, errInvalid
	}
	upload := func(name string, r io.Reader) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := put(ctx, name, r)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			return errors.New("worker release upload failed")
		}
		return nil
	}
	h.Reset()
	if err = upload(a.ObjectKey, io.TeeReader(binary, h)); err != nil {
		return empty, err
	}
	if hex.EncodeToString(h.Sum(nil)) != sum {
		return empty, errInvalid
	}
	for _, file := range []struct {
		name string
		data []byte
	}{{id + ".sig", sig}, {id + ".json", raw}} {
		r := bytes.NewReader(file.data)
		if err = upload(file.name, r); err != nil {
			return empty, err
		}
		if r.Len() != 0 {
			return empty, errInvalid
		}
	}
	return d, nil
}
