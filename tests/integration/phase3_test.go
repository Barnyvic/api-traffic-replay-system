package integration

import (
	"strings"
	"testing"
)

// replayCompared captures a payment, replays it against a local target that answers differently, and returns the
// replay id.
func (s *stack) replayCompared(compare bool) string {
	s.t.Helper()
	tg := newTarget(s.t, nil)
	captureID := s.captureAPayment()
	envID := s.createEnvironment(localEnvBody("local", tg.URL, nil))
	status, job := s.adminDo("POST", "/admin/v1/replays", map[string]any{
		"captureId": "cap_" + captureID, "environmentId": envID,
		"options": map[string]any{
			"confirmMutating": true, "compareResponse": compare,
			"queryOverrides": map[string]any{"access_token": "test-token"},
			"bodyOverrides":  map[string]any{"pin": "0000"},
		},
	})
	if status != 202 {
		s.t.Fatalf("create replay = %d %v", status, job)
	}
	id := job["id"].(string)
	if done := s.waitReplay(id); done["status"] != "COMPLETED" {
		s.t.Fatalf("job = %v", done)
	}
	return id
}

func differences(t *testing.T, item map[string]any) string {
	t.Helper()
	var out []string
	for _, d := range item["comparison"].(map[string]any)["differences"].([]any) {
		m := d.(map[string]any)
		out = append(out, m["kind"].(string)+" "+m["path"].(string))
	}
	return strings.Join(out, ",")
}

func TestReplayComparisonReportsWhatDiffers(t *testing.T) {
	s := newStack(t, opts{upstream: paymentsUpstream()})
	id := s.replayCompared(true)

	for _, method := range []string{"GET", "POST"} {
		status, body := s.adminDo(method, "/admin/v1/replays/"+id+"/comparison", nil)
		if status != 200 {
			t.Fatalf("%s comparison = %d %v", method, status, body)
		}
		if sum := body["summary"].(map[string]any); sum["MISMATCH"] != float64(1) || sum["MATCH"] != float64(0) {
			t.Errorf("%s summary = %v", method, sum)
		}
		item := body["results"].([]any)[0].(map[string]any)
		if item["status"] != "MISMATCH" {
			t.Fatalf("%s item = %v", method, item)
		}
		if got := differences(t, item); got != "changed $.id,missing $.received,added $.status" {
			t.Errorf("%s differences = %s", method, got)
		}
	}

	_, results := s.adminDo("GET", "/admin/v1/replays/"+id+"/results", nil)
	if res := results["items"].([]any)[0].(map[string]any); res["comparisonStatus"] != "MISMATCH" {
		t.Errorf("result = %v", res)
	}
}

func TestIgnoredPathsMakeTheReplayMatch(t *testing.T) {
	s := newStack(t, opts{upstream: paymentsUpstream(), ignorePaths: []string{"$.id", "$.status", "$.received"}})
	id := s.replayCompared(true)

	_, body := s.adminDo("GET", "/admin/v1/replays/"+id+"/comparison", nil)
	if item := body["results"].([]any)[0].(map[string]any); item["status"] != "MATCH" {
		t.Fatalf("comparison = %v", item)
	}
}

func TestComparisonIsOptInButCanBeRecomputed(t *testing.T) {
	s := newStack(t, opts{upstream: paymentsUpstream()})
	id := s.replayCompared(false)

	_, body := s.adminDo("GET", "/admin/v1/replays/"+id+"/comparison", nil)
	if sum := body["summary"].(map[string]any); sum["NOT_COMPARED"] != float64(1) {
		t.Fatalf("summary = %v", sum)
	}
	_, body = s.adminDo("POST", "/admin/v1/replays/"+id+"/comparison", nil)
	if sum := body["summary"].(map[string]any); sum["MISMATCH"] != float64(1) {
		t.Fatalf("recomputed summary = %v", sum)
	}
	_, body = s.adminDo("GET", "/admin/v1/replays/"+id+"/comparison", nil)
	if sum := body["summary"].(map[string]any); sum["MISMATCH"] != float64(1) {
		t.Errorf("the recomputed comparison must be stored: %v", sum)
	}

	if status, _ := s.adminDo("GET", "/admin/v1/replays/rpl_00000000-0000-0000-0000-000000000000/comparison", nil); status != 404 {
		t.Errorf("unknown replay = %d", status)
	}
}
