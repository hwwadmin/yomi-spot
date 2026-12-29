package cvm

import (
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/hwwadmin/yomi-spot/provider"
)

type exchange func(*http.Request) (*http.Response, error)

func (f exchange) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// 在最终传输处截断官方 SDK 请求，验证实际序列化和响应解析。不会连接腾讯云。
func TestSDKTransport(t *testing.T) {
	cfg := config(nil)
	cfg.Credentials = &Credentials{SecretID: "test-id", SecretKey: "test-key", Token: ""}
	a, err := New(scope, cfg)
	if err != nil {
		t.Fatal(err)
	}
	var actions []string
	a.client.(*sdkClient).client.WithHttpTransport(exchange(func(r *http.Request) (*http.Response, error) {
		action := strings.Join(r.Header["X-TC-Action"], "")
		actions = append(actions, action)
		if strings.Join(r.Header["X-TC-Region"], "") != scope.Region || r.Header.Get("Authorization") == "" {
			t.Fatal("missing region or authentication")
		}
		data, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatal(err)
		}
		var body map[string]any
		if json.Unmarshal(data, &body) != nil || strings.Contains(string(data), "test-key") {
			t.Fatal("bad request body")
		}
		var reply string
		switch action {
		case run:
			if body["InstanceChargeType"] != "SPOTPAID" || body["InstanceCount"] != float64(1) || body["ClientToken"] != "token" || body["UserData"] != "cmV2LTE=" || body["LoginSettings"] != nil {
				t.Fatal("unexpected launch parameters")
			}
			reply = `{"Response":{"RequestId":"create","InstanceIdSet":["ins-1"]}}`
		case describe:
			if body["InstanceIds"] != nil && body["Filters"] != nil {
				t.Fatal("mixed selectors")
			}
			if body["Filters"] != nil && len(body["Filters"].([]any)) != 4 {
				t.Fatal("bad discovery filters")
			}
			reply = `{"Response":{"RequestId":"observe","TotalCount":1,"InstanceSet":[{"InstanceId":"ins-1","InstanceChargeType":"SPOTPAID","InstanceState":"RUNNING","CreatedTime":"2026-01-01T00:00:00Z","Tags":[{"Key":"yomi-managed","Value":"spot"},{"Key":"yomi-namespace","Value":"example"},{"Key":"yomi-pool","Value":"batch"},{"Key":"yomi-node","Value":"node"},{"Key":"yomi-create","Value":"create"}]}]}}`
		case terminate:
			ids := body["InstanceIds"].([]any)
			if len(ids) != 1 || ids[0] != "ins-1" {
				t.Fatal("unexpected termination target")
			}
			reply = `{"Response":{"RequestId":"terminate"}}`
		default:
			t.Fatal("unexpected action")
		}
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(reply))}, nil
	}))
	c, err := a.Create(t.Context(), request())
	if err != nil || c.Instance == nil || c.RequestID != "create" {
		t.Fatal(c, err)
	}
	inv, err := a.Discover(t.Context(), provider.Filter{Scope: scope, Pool: own.Pool, CreateOperationID: own.CreateOperationID})
	if err != nil || !inv.Complete || len(inv.Instances) != 1 || inv.Instances[0].CreatedAt.IsZero() || inv.Instances[0].Instance != *c.Instance {
		t.Fatal(inv, err)
	}
	end, err := a.Terminate(t.Context(), provider.TerminateRequest{Instance: *c.Instance, Owner: own, OperationID: "end"})
	if err != nil || end.Status != provider.Accepted || end.RequestID != "terminate" || !slices.Equal(actions, []string{run, describe, describe, terminate}) {
		t.Fatal(end, err, actions)
	}
}

func TestReleaseEvidence(t *testing.T) {
	for state, want := range map[string]provider.InstanceState{
		"RUNNING": provider.Running, "STOPPED": provider.Stopped, "PENDING": provider.Provisioning, "SHUTDOWN": provider.Terminating, "TERMINATING": provider.Terminating, "LAUNCH_FAILED": provider.InstanceUnknown, "": provider.InstanceUnknown, "TERMINATED": provider.Released,
	} {
		if got := observedState(Instance{State: state}); got != want {
			t.Fatal(state, got)
		}
	}
	for state, want := range map[string]provider.InstanceState{"": provider.Released, "RUNNING": provider.Running, "LAUNCH_FAILED": provider.InstanceUnknown, "SHUTDOWN": provider.Terminating} {
		if got := observedState(Instance{State: state, LatestOperation: terminate, LatestOperationState: "SUCCESS"}); got != want {
			t.Fatal(state, got)
		}
	}
}
