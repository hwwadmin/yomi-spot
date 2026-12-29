package guest

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type transport func(*http.Request) (*http.Response, error)

func (f transport) Do(r *http.Request) (*http.Response, error) { return f(r) }
func TestMetadata(t *testing.T) {
	code := 404
	body := ""
	values := map[string]string{"instance-id": "ins-123", "placement/region": "ap-shanghai", "app-id": "123456"}
	g, err := New(Config{Client: transport(func(r *http.Request) (*http.Response, error) {
		if r.Method != "GET" || !strings.HasPrefix(r.URL.String(), metadata) {
			t.Fatal("wrong endpoint")
		}
		if _, ok := r.Context().Deadline(); !ok {
			t.Fatal("no timeout")
		}
		k := strings.TrimPrefix(r.URL.String(), metadata)
		val, status := body, code
		if k != "spot/termination-time" {
			var ok bool
			val, ok = values[k]
			if !ok {
				t.Fatal(k)
			}
			status = 200
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(val))}, nil
	})})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	id, err := g.Identity(ctx)
	if err != nil || id.Provider != "tencent" || id.Account != "123456" || id.Region != "ap-shanghai" || id.ID != "ins-123" {
		t.Fatal(id, err)
	}
	if n, err := g.Interruption(ctx); err != nil || n != nil {
		t.Fatal(n, err)
	}
	code = 200
	body = "2018-08-18 12:05:33\n"
	expected := time.Date(2018, 8, 18, 4, 5, 33, 0, time.UTC)
	n, err := g.Interruption(ctx)
	if err != nil || !n.Deadline.Equal(expected) {
		t.Fatal(n, err)
	}
	n.Deadline = time.Time{}
	body = "2018-08-18 12:07:33"
	n, err = g.Interruption(ctx)
	if err != nil || !n.Deadline.Equal(expected) {
		t.Fatal("postponed interruption")
	}
	body = "2018-08-18 12:04:33"
	_, _ = g.Interruption(ctx)
	code = 404
	n, err = g.Interruption(ctx)
	if err != nil || !n.Deadline.Equal(expected.Add(-time.Minute)) {
		t.Fatal("lost earlier interruption")
	}
	for _, status := range []int{200, 302, 500} {
		code, body = status, "bad"
		if _, err = g.Interruption(ctx); err == nil {
			t.Fatal(status)
		}
	}
	values["instance-id"] = "invalid"
	if _, err := g.Identity(ctx); err == nil {
		t.Fatal("unknown instance")
	}
}
func TestMetadataFailure(t *testing.T) {
	g, _ := New(Config{Client: transport(func(r *http.Request) (*http.Response, error) { return nil, errors.New("private") })})
	if _, err := g.Interruption(context.Background()); err == nil || strings.Contains(err.Error(), "private") {
		t.Fatal(err)
	}
}

func TestDeploymentID(t *testing.T) {
	for _, tc := range []struct {
		code       int
		body, want string
	}{{200, "v1.0-4\n", "v1.0-4"}, {200, "../x", ""}, {200, "a\nb", ""}, {200, strings.Repeat("a", 129), ""}, {404, "v1", ""}, {302, "v1", ""}} {
		g, err := New(Config{Client: transport(func(r *http.Request) (*http.Response, error) {
			if r.URL.String() != "http://metadata.tencentyun.com/latest/user-data" {
				t.Fatal(r.URL)
			}
			return &http.Response{StatusCode: tc.code, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
		})})
		if err != nil {
			t.Fatal(err)
		}
		got, err := g.DeploymentID(t.Context())
		if got != tc.want || (err == nil) != (tc.want != "") {
			t.Fatal(got, err)
		}
	}
}
