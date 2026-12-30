package peer

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
)

// freeAddress is one on which nothing listens, so that a connection is refused.
func freeAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func refusedClient(address string, refusedFor time.Duration) *HTTPClient {
	c := NewHTTPClient(config.Targets{System: "http://" + address}, time.Minute,
		TokenFunc(func(context.Context) (string, error) { return "t", nil }), nil)
	c.RefusedFor, c.RefusedPause = refusedFor, 5*time.Millisecond
	return c
}

func TestARefusedCallIsMadeAgainWithItsBody(t *testing.T) {
	address := freeAddress(t)
	c := refusedClient(address, 20*time.Second)
	var got atomic.Value
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		got.Store(string(body))
	}))
	server.Listener.Close()
	answered := make(chan Exchange, 1)
	go func() {
		body := `{"dryRun":false}`
		answered <- c.Post(context.Background(), TargetSystem, "/gc", &body)
	}()
	time.Sleep(50 * time.Millisecond) // some refused tries, as while a service is redeployed
	l, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	server.Listener = l
	server.Start()
	defer server.Close()
	if x := <-answered; !x.Answer.OK() || got.Load() != `{"dryRun":false}` {
		t.Errorf("answer %+v, the service got %v", x.Answer, got.Load())
	}
}

func TestAServiceThatStaysAwayIsWaitedForOnce(t *testing.T) {
	address := freeAddress(t)
	c := refusedClient(address, 100*time.Millisecond)
	for i := range 3 {
		x := c.Get(context.Background(), TargetSystem, "/x")
		if x.Answer.Error == nil || !strings.Contains(*x.Answer.Error, "connection refused") || x.Answer.Interrupted {
			t.Fatalf("call %d: %+v", i, x.Answer)
		}
		if i == 0 {
			c.RefusedFor = time.Hour // a further wait would not end
		}
	}
	// Once it has answered, it is worth a wait again.
	l, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	server.Listener.Close()
	server.Listener = l
	server.Start()
	defer server.Close()
	if x := c.Get(context.Background(), TargetSystem, "/x"); !x.Answer.OK() || c.isAway(TargetSystem) {
		t.Errorf("after its return: %+v", x.Answer)
	}
}

func TestTheEndOfARunEndsTheWait(t *testing.T) {
	c := refusedClient(freeAddress(t), time.Hour)
	c.RefusedPause = time.Minute
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(30*time.Millisecond, cancel)
	if x := c.Get(ctx, TargetSystem, "/x"); !x.Answer.Interrupted {
		t.Errorf("a run that ends: %+v", x.Answer)
	}
	if x := c.GetWithTimeout(context.Background(), TargetSystem, "/x", 30*time.Millisecond); x.Answer.Interrupted || x.Answer.Error == nil || !strings.Contains(*x.Answer.Error, "connection refused") {
		t.Errorf("the call's own time limit: %+v", x.Answer)
	}
}

func TestABrokenCallIsNotMadeAgain(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		conn, _, _ := w.(http.Hijacker).Hijack()
		conn.Close()
	}))
	defer server.Close()
	c := refusedClient(strings.TrimPrefix(server.URL, "http://"), time.Hour)
	body := "{}"
	if x := c.Post(context.Background(), TargetSystem, "/gc", &body); x.Answer.Error == nil || calls.Load() != 1 {
		t.Errorf("%d calls, %+v", calls.Load(), x.Answer)
	}
}

// Only a call that never got a connection is unreached: a slow service is there.
func TestUnreachedIsWithoutAConnection(t *testing.T) {
	gone := refusedClient(freeAddress(t), 0).Get(context.Background(), TargetSystem, "/x").Answer
	if gone.Error == nil || !gone.Unreached {
		t.Errorf("refused: %+v", gone)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer server.Close()
	slow := refusedClient(server.Listener.Addr().String(), 0).GetWithTimeout(context.Background(), TargetSystem, "/x", 50*time.Millisecond).Answer
	if slow.Error == nil || slow.Unreached {
		t.Errorf("too slow: %+v", slow)
	}
}
