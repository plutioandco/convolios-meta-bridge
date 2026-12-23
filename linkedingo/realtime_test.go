package linkedingo

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

// sendTo answers every LinkedIn request from a local test server.
type sendTo struct {
	target *url.URL
	next   http.RoundTripper
}

func (s sendTo) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.URL.Scheme, r.URL.Host = s.target.Scheme, s.target.Host
	return s.next.RoundTrip(r)
}

// streamFrom opens the realtime stream against a server whose /realtime/connect writes the given lines, one
// every gap, then holds the stream open saying nothing until the client hangs up.
func streamFrom(t *testing.T, lines int, gap time.Duration) (time.Duration, error) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/realtime/connect") {
			return // our heartbeat POSTs: answered
		}
		w.Header().Set("Content-Type", contentTypeTextEventStream)
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		for range lines {
			_, _ = io.WriteString(w, "data: {\"com.linkedin.realtimefrontend.Heartbeat\":{}}\n\n")
			w.(http.Flusher).Flush()
			select {
			case <-time.After(gap):
			case <-r.Context().Done():
				return
			}
		}
		<-r.Context().Done()
	}))
	defer srv.Close()
	target, _ := url.Parse(srv.URL)
	jar, err := NewJarFromCookieHeader(`JSESSIONID="ajax:1"; li_at=test`)
	if err != nil {
		t.Fatal(err)
	}
	c := NewClient(context.Background(), URN{}, jar, "", "", "", Handlers{})
	c.http.Transport = sendTo{target, srv.Client().Transport}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	up, err := c.readRealtimeStream(ctx)
	c.realtimeWaitGroup.Wait()
	if ctx.Err() != nil {
		t.Fatalf("the stream was never given up: still reading after %s", up)
	}
	return up, err
}

// A stream that stays open but stops sending is redialed, not read forever while the account says Active.
func TestRealtimeSilentStreamIsRedialed(t *testing.T) {
	defer func(was time.Duration) { realtimeSilenceLimit = was }(realtimeSilenceLimit)
	realtimeSilenceLimit = 300 * time.Millisecond

	up, err := streamFrom(t, 1, 0)
	if !errors.Is(err, errRealtimeStreamRead) || !strings.Contains(err.Error(), "nothing for") {
		t.Fatalf("a silent stream should end as a dead read, got %v", err)
	}
	if up < realtimeSilenceLimit || up > 3*realtimeSilenceLimit {
		t.Fatalf("a silent stream should end after %s of silence, ended after %s", realtimeSilenceLimit, up)
	}
}

// A stream that keeps sending, for far longer than the limit, is never cut for silence.
func TestRealtimeTalkingStreamIsKept(t *testing.T) {
	defer func(was time.Duration) { realtimeSilenceLimit = was }(realtimeSilenceLimit)
	realtimeSilenceLimit = 300 * time.Millisecond

	// 12 lines 100 ms apart (1.2 s, four limits), then silence.
	up, err := streamFrom(t, 12, 100*time.Millisecond)
	if !errors.Is(err, errRealtimeStreamRead) {
		t.Fatalf("got %v", err)
	}
	if up < 1200*time.Millisecond {
		t.Fatalf("a stream that kept sending was cut after %s", up)
	}
}

// The real limit stays above the stable uptime, so a silent stream redials quietly (no "reconnecting").
func TestRealtimeSilenceLimitIsAStableUptime(t *testing.T) {
	if realtimeSilenceLimit < realtimeStableUptime {
		t.Fatalf("silence limit %s is below the stable uptime %s", realtimeSilenceLimit, realtimeStableUptime)
	}
}
