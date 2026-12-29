package controlhttp

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/protocol"
)

type control struct{ engine.Control }

func (control) Heartbeat(_ context.Context, i engine.Identity, h protocol.Heartbeat) (protocol.Command, error) {
	if i.Principal != "verified" {
		return protocol.Command{}, errors.New("untrusted")
	}
	if h.Sequence == 1 {
		return protocol.Command{}, protocol.ErrRegisterRequired
	}
	return protocol.Command{}, errors.New("private detail")
}

func TestIdentityAndEnvelope(t *testing.T) {
	identity := func(*http.Request) (engine.Identity, error) { return engine.Identity{Principal: "verified"}, nil }
	for _, tt := range []struct {
		auth   bool
		data   string
		status int
	}{
		{false, "{}", 403}, {true, "{}{}", 409}, {true, "{}", 409}, {true, `{"Sequence":1}`, 410}, {true, strings.Repeat(" ", maxMessage) + "{}", 409},
	} {
		f := identity
		if !tt.auth {
			f = nil
		}
		res := httptest.NewRecorder()
		Handler(control{}, f).ServeHTTP(res, httptest.NewRequest("POST", "/heartbeat", strings.NewReader(tt.data)))
		if res.Code != tt.status || res.Body.Len() != 0 {
			t.Fatal(res.Code, res.Body)
		}
	}
}

func TestHTTPSClient(t *testing.T) {
	for _, url := range []string{"http://host", "https://user@host", "https://host?key=value", "https://host/#x"} {
		if _, err := NewClient(url, http.DefaultClient); err == nil {
			t.Fatalf("accepted %s", url)
		}
	}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/control/heartbeat":
			w.WriteHeader(503)
		case "/control/register":
			http.Redirect(w, r, "/wrong", 307)
		default:
			t.Error("followed redirect")
		}
	}))
	defer server.Close()
	client, err := NewClient(server.URL+"/control/", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = client.Register(t.Context(), protocol.Registration{}); !errors.Is(err, errControl) {
		t.Fatal(err)
	}
	if _, err = client.Heartbeat(t.Context(), protocol.Heartbeat{}); !errors.Is(err, protocol.ErrUnavailable) {
		t.Fatal(err)
	}
}

func (control) Register(_ context.Context, _ engine.Identity, r protocol.Registration) (protocol.Registered, error) {
	if r.BootID == "waiting" {
		return protocol.Registered{}, protocol.ErrUnavailable
	}
	return protocol.Registered{}, errors.New("unverified worker")
}

func TestHTTPSRegistrationDistinguishesRetryFromRejection(t *testing.T) {
	server := httptest.NewTLSServer(Handler(control{}, func(r *http.Request) (protocol.Identity, error) { return protocol.Identity{Principal: "verified"}, nil }))
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	for boot, want := range map[string]error{"waiting": protocol.ErrUnavailable, "foreign": errControl} {
		_, err = client.Register(t.Context(), protocol.Registration{BootID: boot})
		if !errors.Is(err, want) {
			t.Fatal(boot, err)
		}
	}
}
