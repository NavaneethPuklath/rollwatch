package report

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/anthropics/anthropic-sdk-go/v2"
	"github.com/anthropics/anthropic-sdk-go/v2/option"

	"github.com/NavaneethPuklath/rollwatch/internal/verdict"
)

func TestRedact(t *testing.T) {
	for _, in := range []string{
		"password=HIDEME", `{"api_key": "HIDEME"}`, "Authorization: Bearer HIDEME", "DB_PASSWORD: 'HIDE HIDEME'",
		"postgres://app:HIDEME@db:5432/shop", "-----BEGIN PRIVATE KEY-----\nHIDEME\n-----END PRIVATE KEY-----", "?token=HIDEME&x=1",
	} {
		if out := Redact(in); strings.Contains(out, "HIDEME") || !strings.Contains(out, "[redacted") {
			t.Errorf("%q became %q", in, out)
		}
	}
	const plain = "GET /cart 500 in 12ms from 10.0.0.4:8080"
	if got := Redact(plain); got != plain {
		t.Errorf("changed a normal line: %q", got)
	}
}

func summarizer(t *testing.T, status int, reply string, sent *string) *Summarizer {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		*sent = string(body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		io.WriteString(w, reply)
	}))
	t.Cleanup(s.Close)
	return &Summarizer{anthropic.NewClient(option.WithBaseURL(s.URL), option.WithAPIKey("test"), option.WithMaxRetries(0))}
}

func TestSummarize(t *testing.T) {
	const ok = `{"id":"m","type":"message","role":"assistant","model":"claude-opus-5-6","stop_reason":"end_turn","content":[{"type":"text","text":"Bad config."}],"usage":{"input_tokens":1,"output_tokens":1}}`
	var sent string
	md := Report{Deployment: "shop/cart", Decision: verdict.Decision{Reason: "pod-failure"}, Logs: "secret=HIDEME"}.Markdown()
	got, err := summarizer(t, 200, ok, &sent).Summarize(context.Background(), md)
	if err != nil || got != "Bad config." {
		t.Fatalf("got %q, %v", got, err)
	}
	if strings.Contains(sent, "HIDEME") || !strings.Contains(sent, "shop/cart") {
		t.Fatalf("unexpected request: %s", sent)
	}

	refused := strings.Replace(ok, "end_turn", "refusal", 1)
	if _, err := summarizer(t, 200, refused, &sent).Summarize(context.Background(), md); err == nil {
		t.Error("a refusal must be an error")
	}
	if _, err := summarizer(t, 500, `{}`, &sent).Summarize(context.Background(), md); err == nil {
		t.Error("a server error must be an error")
	}
}
