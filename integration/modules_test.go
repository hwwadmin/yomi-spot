//go:build modulecheck

package integration

import (
	"archive/zip"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

const coreModule = "github.com/hwwadmin/yomi-spot"

// 将源码按模块边界打成一次性文件代理，只供离线验收。正式发布使用 Git 标签。
func stageModule(t *testing.T, root, proxy, name, version string) {
	t.Helper()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	base := filepath.Join(proxy, name, "@v")
	check(os.MkdirAll(base, 0700))
	write := func(file string, b []byte) { check(os.WriteFile(filepath.Join(base, file), b, 0600)) }
	mod, err := os.ReadFile(filepath.Join(root, "go.mod"))
	check(err)
	if strings.Contains(string(mod), "replace ") || name != coreModule && !strings.Contains(string(mod), coreModule+" "+version+"\n") {
		t.Fatalf("unexpected release dependency in %s", name)
	}
	write("list", []byte(version+"\n"))
	write(version+".mod", mod)
	write(version+".info", fmt.Appendf(nil, `{"Version":%q,"Time":"2026-01-01T00:00:00Z"}`, version))
	file, err := os.Create(filepath.Join(base, version+".zip"))
	check(err)
	defer file.Close()
	zw := zip.NewWriter(file)
	rootFS := os.DirFS(root)
	check(fs.WalkDir(rootFS, ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != "." {
				if strings.HasPrefix(d.Name(), ".") || d.Name() == "vendor" {
					return fs.SkipDir
				}
				if _, err := fs.Stat(rootFS, path+"/go.mod"); err == nil {
					return fs.SkipDir
				}
			}
			return nil
		}
		if !d.Type().IsRegular() || !(path == "go.mod" || path == "go.sum" || path == "LICENSE" || strings.HasSuffix(path, ".go") || strings.HasSuffix(path, ".sql")) {
			return nil
		}
		body, err := fs.ReadFile(rootFS, path)
		if err != nil {
			return err
		}
		w, err := zw.Create(name + "@" + version + "/" + path)
		if err != nil {
			return err
		}
		_, err = w.Write(body)
		return err
	}))
	check(zw.Close())
}

func fileProxy(path string) string {
	path = filepath.ToSlash(path)
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	return (&url.URL{Scheme: "file", Path: path}).String()
}

// 默认只用本地文件代理。显式指定已发布的版本时通过宿主 Go 环境全新下载并校验。
func TestIndependentModules(t *testing.T) {
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	env := []string{"GOWORK=off", "GOTOOLCHAIN=local", "GOFLAGS=-modcacherw"}
	run := func(t *testing.T, dir string, args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "go", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), env...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("go %s: %v\n%s", args, err, out)
		}
		return string(out)
	}
	version := os.Getenv("YOMI_SPOT_RELEASE_VERSION")
	if version == "" {
		version = "v0.1.0-rc.1"
		proxy := t.TempDir()
		cache := strings.TrimSpace(run(t, root, "env", "GOMODCACHE"))
		for _, suffix := range []string{"", "/postgres", "/provider/tencent/cvm"} {
			stageModule(t, filepath.Join(root, suffix), proxy, coreModule+suffix, version)
		}
		env = append(env, "GOPROXY="+fileProxy(proxy)+","+fileProxy(filepath.Join(cache, "cache", "download")), "GONOPROXY=none", "GOSUMDB=off")
	}
	if !regexp.MustCompile(`^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9a-zA-Z.-]+)?$`).MatchString(version) {
		t.Fatal("invalid version")
	}
	env = append(env, "GOMODCACHE="+t.TempDir())
	for _, tc := range []struct{ name, modules, imports, asserts, forbid string }{
		{"worker", "core", "worker controlhttp", "var _ = worker.New; var _ = controlhttp.NewClient", "/engine tencentcloud-sdk-go"},
		{"table-worker", "postgres", "postgres/pgqueue/tableworker", "var _ = tableworker.BindWorker[int,int]; var _ = tableworker.OpenSingle[int,int]; var _ = tableworker.Options{NeedsWorkDir:true}", "/engine tencentcloud-sdk-go"},
		{"host", "postgres", "postgres/pghost managementhttp", "var _ = pghost.StartMapped[int,int]; var _ = managementhttp.NewClient", "/worker tencentcloud-sdk-go"},
		{"cvm", "provider/tencent/cvm", "provider/tencent/cvm", "var _ = cvm.Bind; var _ = cvm.New", "/worker /postgres/pgqueue"},
		{"combined", "postgres provider/tencent/cvm", "postgres/pghost provider/tencent/cvm deploy", "var _ = pghost.Start; var _ = cvm.New; var _ = deploy.Publish", "/worker"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			mod := "module example.org/consumer\n\ngo 1.26.0\n"
			for _, m := range strings.Fields(tc.modules) {
				name := coreModule
				if m != "core" {
					name += "/" + m
				}
				mod += "require " + name + " " + version + "\n"
			}
			src := "package consumer\n"
			for _, pkg := range strings.Fields(tc.imports) {
				src += fmt.Sprintf("import %q\n", coreModule+"/"+pkg)
			}
			for file, data := range map[string]string{"go.mod": mod, "consumer.go": src + tc.asserts + "\n"} {
				if err := os.WriteFile(filepath.Join(dir, file), []byte(data), 0600); err != nil {
					t.Fatal(err)
				}
			}
			run(t, dir, "build", "-mod=mod", "./...")
			// 独立检查整个发布模块，包括消费入口未直接引用的包和示例。
			if tc.name == "worker" || tc.name == "table-worker" || tc.name == "cvm" {
				path := coreModule
				if tc.modules != "core" {
					path += "/" + tc.modules
				}
				run(t, dir, "build", "-mod=mod", path+"/...")
			}
			run(t, dir, "build", "-mod=readonly", "./...")
			run(t, dir, "mod", "verify")
			selected := strings.TrimSpace(run(t, dir, "list", "-mod=readonly", "-m", "-f", "{{.Version}}", coreModule))
			if selected != version {
				t.Fatalf("selected core version %q", selected)
			}
			deps := run(t, dir, "list", "-mod=readonly", "-deps", "./...")
			for _, bad := range strings.Fields(tc.forbid) {
				if strings.HasPrefix(bad, "/") {
					bad = coreModule + bad
				}
				if strings.Contains(deps, bad) {
					t.Fatal("unexpected dependency", bad)
				}
			}
		})
	}
}
