//go:build gormcheck

package integration

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// 在临时消费模块验证 GORM，三个发布模块无需增加 ORM 依赖。
func TestGORMHost(t *testing.T) {
	if os.Getenv("YOMI_SPOT_TEST_DSN") == "" {
		t.Skip("requires an isolated PostgreSQL database")
	}
	dir := t.TempDir()
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	mod := fmt.Sprintf(`module example.test/reports

go 1.26.0

require (
 github.com/hwwadmin/yomi-spot v0.1.0-rc.1
 github.com/hwwadmin/yomi-spot/postgres v0.1.0-rc.1
 gorm.io/driver/postgres v1.6.3
 gorm.io/gorm v1.31.2
)
replace github.com/hwwadmin/yomi-spot => %q
replace github.com/hwwadmin/yomi-spot/postgres => %q
`, filepath.ToSlash(root), filepath.ToSlash(filepath.Join(root, "postgres")))
	src, err := os.ReadFile("testdata/gorm/transaction_test.go")
	if err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{"go.mod": []byte(mod), "transaction_test.go": src} {
		if err = os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.CommandContext(t.Context(), "go", "test", "-mod=mod", "-count=1", ".")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("GORM host: %v\n%s", err, out)
	}
}
