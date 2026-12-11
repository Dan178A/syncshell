package server

import (
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Dan178A/syncshell/sync-server/internal/store"
)

func newTestServer(t *testing.T) (*httptest.Server, *store.Memory) {
	t.Helper()
	memory := store.NewMemory()
	server := httptest.NewServer(New(memory, log.New(io.Discard, "", 0)))
	t.Cleanup(server.Close)
	return server, memory
}

func pushBody(t *testing.T, events ...store.Event) string {
	t.Helper()
	payload, err := json.Marshal(pushRequest{ClientID: "test", Events: events})
	if err != nil {
		t.Fatal(err)
	}
	return string(payload)
}

func testEvent(key, value string) store.Event {
	payload, _ := json.Marshal(map[string]string{"record_id": key, "value": value})
	return store.Event{
		IdempotencyKey: key,
		Entity:         "note",
		Operation:      "upsert",
		Payload:        payload,
		CreatedAt:      1,
	}
}

func TestPushAndPullOverHTTP(t *testing.T) {
	server, _ := newTestServer(t)
	body := pushBody(t, testEvent("a", "1"), testEvent("b", "2"))

	response := postJSON(t, server.URL+"/v1/sync/push", body)
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status %d", response.StatusCode)
	}
	var pushed store.PushResult
	decode(t, response.Body, &pushed)
	if pushed.Accepted != 2 || pushed.Cursor != 2 {
		t.Fatalf("push inesperado: %+v", pushed)
	}

	response = postJSON(t, server.URL+"/v1/sync/push", body)
	defer response.Body.Close()
	var replay store.PushResult
	decode(t, response.Body, &replay)
	if replay.Accepted != 0 || replay.Duplicates != 2 || replay.Cursor != 2 {
		t.Fatalf("reenvío inesperado: %+v", replay)
	}

	response = get(t, server.URL+"/v1/sync/pull?since=0&limit=1")
	defer response.Body.Close()
	var first pullResponse
	decode(t, response.Body, &first)
	if len(first.Events) != 1 || first.Events[0].Cursor != 1 || first.Cursor != 1 || !first.HasMore {
		t.Fatalf("primera página: %+v", first)
	}

	response = get(t, server.URL+"/v1/sync/pull?since=1&limit=1")
	defer response.Body.Close()
	var second pullResponse
	decode(t, response.Body, &second)
	if len(second.Events) != 1 || second.Events[0].Cursor != 2 || second.Cursor != 2 || second.HasMore {
		t.Fatalf("segunda página: %+v", second)
	}

	response = get(t, server.URL+"/v1/sync/pull?since=2")
	defer response.Body.Close()
	var empty pullResponse
	decode(t, response.Body, &empty)
	if len(empty.Events) != 0 || empty.Cursor != 2 || empty.HasMore {
		t.Fatalf("página vacía: %+v", empty)
	}
}

func TestConflictReturns409(t *testing.T) {
	server, _ := newTestServer(t)
	response := postJSON(t, server.URL+"/v1/sync/push", pushBody(t, testEvent("a", "1")))
	response.Body.Close()

	response = postJSON(t, server.URL+"/v1/sync/push", pushBody(t, testEvent("a", "2")))
	defer response.Body.Close()
	if response.StatusCode != http.StatusConflict {
		t.Fatalf("status %d", response.StatusCode)
	}
	var envelope errorEnvelope
	decode(t, response.Body, &envelope)
	if envelope.Error.Code != "conflict" || !strings.Contains(envelope.Error.Message, "a") {
		t.Fatalf("error inesperado: %+v", envelope)
	}
}

func TestInvalidRequests(t *testing.T) {
	server, _ := newTestServer(t)
	cases := []struct {
		name   string
		method string
		url    string
		body   string
		status int
		code   string
	}{
		{"json inválido", http.MethodPost, "/v1/sync/push", "{", http.StatusBadRequest, "invalid_json"},
		{"lote vacío", http.MethodPost, "/v1/sync/push", `{"events":[]}`, http.StatusBadRequest, "empty_batch"},
		{"evento inválido", http.MethodPost, "/v1/sync/push", pushBody(t, store.Event{IdempotencyKey: "k", Entity: "note", Operation: "merge", Payload: json.RawMessage(`{}`)}), http.StatusBadRequest, "invalid_event"},
		{"since inválido", http.MethodGet, "/v1/sync/pull?since=-1", "", http.StatusBadRequest, "invalid_since"},
		{"limit inválido", http.MethodGet, "/v1/sync/pull?limit=abc", "", http.StatusBadRequest, "invalid_limit"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			request, err := http.NewRequest(testCase.method, server.URL+testCase.url, strings.NewReader(testCase.body))
			if err != nil {
				t.Fatal(err)
			}
			response, err := http.DefaultClient.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			if response.StatusCode != testCase.status {
				t.Fatalf("status %d, esperado %d", response.StatusCode, testCase.status)
			}
			var envelope errorEnvelope
			decode(t, response.Body, &envelope)
			if envelope.Error.Code != testCase.code {
				t.Fatalf("código %q, esperado %q", envelope.Error.Code, testCase.code)
			}
		})
	}
}

func TestMethodNotAllowed(t *testing.T) {
	server, _ := newTestServer(t)
	response := get(t, server.URL+"/v1/sync/push")
	defer response.Body.Close()
	if response.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("status %d", response.StatusCode)
	}
}

func TestHealth(t *testing.T) {
	server, _ := newTestServer(t)
	response := get(t, server.URL+"/healthz")
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status %d", response.StatusCode)
	}
	var payload map[string]string
	decode(t, response.Body, &payload)
	if payload["status"] != "ok" {
		t.Fatalf("payload %+v", payload)
	}
}

func TestEmptyPullIsArray(t *testing.T) {
	server, _ := newTestServer(t)
	response := get(t, server.URL+"/v1/sync/pull?since=0")
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), `"events":[]`) {
		t.Fatalf("events debe serializarse como []: %s", body)
	}
}

func postJSON(t *testing.T, url, body string) *http.Response {
	t.Helper()
	response, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	return response
}

func get(t *testing.T, url string) *http.Response {
	t.Helper()
	response, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	return response
}

func decode(t *testing.T, reader io.Reader, target any) {
	t.Helper()
	if err := json.NewDecoder(reader).Decode(target); err != nil {
		t.Fatalf("decodificar respuesta: %v", err)
	}
}
