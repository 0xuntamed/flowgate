package edge

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// T1-01: a non-stream request returns the backend's JSON plus Flowgate's
// headers.
func TestNonStream(t *testing.T) {
	_, mockURL := startMock(t, fastMock())
	g := startGateway(t, mockURL)

	resp := post(t, t.Context(), g.url, nonStream(streamBody))
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "application/json", resp.Header.Get("Content-Type"))
	assert.NotEmpty(t, resp.Header.Get("X-Flowgate-Request-Id"))
	u, _ := url.Parse(mockURL)
	assert.Equal(t, u.Host, resp.Header.Get("X-Flowgate-Backend"))
	assert.Equal(t, "0", resp.Header.Get("X-Flowgate-Queue-Ms"))

	body := string(must(io.ReadAll(resp.Body)))
	assert.Equal(t, "chat.completion", gjson.Get(body, "object").Str)
	assert.Equal(t, "model-v1", gjson.Get(body, "model").Str, "the response keeps the backend's model name (P1-Q3)")
	assert.Equal(t, int64(5), gjson.Get(body, "usage.completion_tokens").Int())
}

func TestStream(t *testing.T) {
	_, mockURL := startMock(t, fastMock())
	g := startGateway(t, mockURL)

	resp := post(t, t.Context(), g.url, streamBody)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "text/event-stream", resp.Header.Get("Content-Type"))
	assert.NotEmpty(t, resp.Header.Get("X-Flowgate-Request-Id"))

	data, err := sseData(resp.Body)
	require.NoError(t, err)
	assert.Len(t, tokensOf(data), 5)
	assert.Equal(t, "[DONE]", data[len(data)-1])
}

// T1-02: the backend receives the client's bytes, except model and
// stream_options.include_usage.
func TestBodyRewrite(t *testing.T) {
	cases := []struct {
		name, in, want string
	}{
		{
			name: "stream with stream_options",
			in:   `{"model":"chat-large","stream":true,"stream_options":{"include_usage":false,"x":1},"temperature":0.7,"mock":{"completion_tokens":3},"tools":[]}`,
			want: `{"model":"model-v1","stream":true,"stream_options":{"include_usage":true,"x":1},"temperature":0.7,"mock":{"completion_tokens":3},"tools":[]}`,
		},
		{
			name: "stream without stream_options",
			in:   `{"model":"chat-large","stream":true,"n":1}`,
			want: `{"model":"model-v1","stream":true,"n":1,"stream_options":{"include_usage":true}}`,
		},
		{
			name: "non-stream keeps stream_options",
			in:   `{"model":"chat-large","stream":false,"stream_options":{"include_usage":false}}`,
			want: `{"model":"model-v1","stream":false,"stream_options":{"include_usage":false}}`,
		},
		{
			name: "formatting is kept",
			in:   "{\n  \"model\" : \"chat-large\",\n  \"messages\": [ ]\n}",
			want: "{\n  \"model\" : \"model-v1\",\n  \"messages\": [ ]\n}",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := make(chan string, 1)
			backend := fakeBackend(t, func(w http.ResponseWriter, r *http.Request) {
				got <- string(must(io.ReadAll(r.Body)))
				if gjson.Get(c.in, "stream").Bool() {
					w.Header().Set("Content-Type", "text/event-stream")
					fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n")
					return
				}
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, `{"object":"chat.completion"}`)
			})
			g := startGateway(t, backend)
			resp := post(t, t.Context(), g.url, c.in)
			require.Equal(t, http.StatusOK, resp.StatusCode)
			assert.Equal(t, c.want, recv(t, got))
		})
	}
}

// T1-03: the gateway always asks for usage, but the client sees the usage
// chunk only if it asked for it.
func TestUsageChunk(t *testing.T) {
	_, mockURL := startMock(t, fastMock())
	g := startGateway(t, mockURL)

	t.Run("client did not ask", func(t *testing.T) {
		resp := post(t, t.Context(), g.url, streamBody)
		data, err := sseData(resp.Body)
		require.NoError(t, err)
		for _, d := range data {
			assert.False(t, gjson.Get(d, "usage").IsObject(), "no usage chunk: %s", d)
		}
		line := g.logLine(t, resp.Header.Get("X-Flowgate-Request-Id"))
		assert.Equal(t, float64(5), line["completion_tokens"], "usage is still read for the log")
		assert.Positive(t, line["prompt_tokens"])
	})

	t.Run("client asked", func(t *testing.T) {
		body := strings.Replace(streamBody, `"stream":true`, `"stream":true,"stream_options":{"include_usage":true}`, 1)
		data, err := sseData(post(t, t.Context(), g.url, body).Body)
		require.NoError(t, err)
		require.GreaterOrEqual(t, len(data), 2)
		assert.Equal(t, int64(5), gjson.Get(data[len(data)-2], "usage.completion_tokens").Int())
	})
}

// T1-04: each chunk reaches the client when the backend sends it.
func TestNoBuffering(t *testing.T) {
	t.Run("gaps survive the proxy", func(t *testing.T) {
		set := fastMock()
		set.DecodeTPS = 10 // a token every 100 ms
		_, mockURL := startMock(t, set)
		g := startGateway(t, mockURL)

		resp := post(t, t.Context(), g.url, streamBody)
		br := firstToken(t, resp.Body)
		last := time.Now()
		for n := 1; n < 5; {
			line, err := br.ReadString('\n')
			require.NoError(t, err)
			if !isContent(line) {
				continue
			}
			gap := time.Since(last)
			last = time.Now()
			n++
			assert.Greater(t, gap, 50*time.Millisecond, "token %d arrived in a burst", n)
			assert.Less(t, gap, 200*time.Millisecond, "token %d was held back", n)
		}
	})

	t.Run("forwarding a chunk takes under 1 ms at p99 (NFR-04)", func(t *testing.T) {
		set := fastMock()
		set.DecodeTPS = 200
		_, mockURL := startMock(t, set)
		g := startGateway(t, mockURL)

		_, err := sseData(post(t, t.Context(), g.url, withTokens(streamBody, "100")).Body)
		require.NoError(t, err)
		h := g.histogram(t, "flowgate_chunk_forward_seconds", nil)
		require.GreaterOrEqual(t, h.GetSampleCount(), uint64(100))
		if step := clockStep(); step > 50*time.Microsecond {
			// A forward that spans two ticks reads as two ticks, whatever it
			// really took. Linux CI checks the bound.
			t.Skipf("time.Now steps every %v here, too coarse to time 1 ms (%.0f%% read as at most 1 ms)",
				step, 100*fractionAtMost(h, 0.001))
		}
		assert.GreaterOrEqual(t, fractionAtMost(h, 0.001), 0.99)
	})
}

// T1-05: when the client leaves, the backend request ends within 100 ms. The
// mock's open-request counter shows it (NFR-05).
func TestClientDisconnectCancelsUpstream(t *testing.T) {
	waitActive := func(t *testing.T, s interface{ ActiveStreams() int64 }, n int64) time.Duration {
		t.Helper()
		began := time.Now()
		require.Eventually(t, func() bool { return s.ActiveStreams() == n }, 2*time.Second, time.Millisecond)
		return time.Since(began)
	}

	t.Run("mid-stream", func(t *testing.T) {
		set := fastMock()
		set.DecodeTPS = 10
		mock, mockURL := startMock(t, set)
		g := startGateway(t, mockURL)

		ctx, leave := context.WithCancel(t.Context())
		resp := post(t, ctx, g.url, withTokens(streamBody, "1000"))
		firstToken(t, resp.Body)
		leave()
		took := waitActive(t, mock, 0)
		t.Logf("upstream cancelled %v after the client left", took)
		assert.Less(t, took, 100*time.Millisecond)
		assert.Equal(t, "cancelled", g.logLine(t, resp.Header.Get("X-Flowgate-Request-Id"))["outcome"])
	})

	t.Run("while waiting at the backend", func(t *testing.T) {
		set := fastMock()
		set.DecodeTPS, set.MaxConcurrentDecodes = 10, 1
		mock, mockURL := startMock(t, set)
		g := startGateway(t, mockURL)

		direct := strings.Replace(withTokens(streamBody, "1000"), "chat-large", "model-v1", 1)
		firstToken(t, post(t, t.Context(), mockURL, direct).Body) // takes the only slot

		ctx, leave := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, g.url+"/v1/chat/completions", strings.NewReader(streamBody))
			req.Header.Set("Authorization", "Bearer "+keyA)
			if resp, err := http.DefaultClient.Do(req); err == nil {
				resp.Body.Close()
			}
		}()
		waitActive(t, mock, 2)
		leave()
		took := waitActive(t, mock, 1)
		t.Logf("upstream cancelled %v after the client left", took)
		assert.Less(t, took, 100*time.Millisecond)
		<-done
	})

	t.Run("non-stream", func(t *testing.T) {
		set := fastMock()
		set.DecodeTPS = 10
		mock, mockURL := startMock(t, set)
		g := startGateway(t, mockURL)

		ctx, leave := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, g.url+"/v1/chat/completions",
				strings.NewReader(nonStream(withTokens(streamBody, "1000"))))
			req.Header.Set("Authorization", "Bearer "+keyA)
			if resp, err := http.DefaultClient.Do(req); err == nil {
				resp.Body.Close()
			}
		}()
		waitActive(t, mock, 1)
		leave()
		took := waitActive(t, mock, 0)
		t.Logf("upstream cancelled %v after the client left", took)
		assert.Less(t, took, 100*time.Millisecond)
		<-done
	})
}

// The gateway reads each backend response to the end, so its connections go
// back to the pool. Otherwise every request would open a new connection.
func TestUpstreamConnectionsAreReused(t *testing.T) {
	mock, _ := startMock(t, fastMock())
	var conns atomic.Int64
	ts := httptest.NewUnstartedServer(mock.Handler())
	ts.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	ts.Start()
	t.Cleanup(ts.Close)
	g := startGateway(t, ts.URL)

	for range 20 {
		_, err := sseData(post(t, t.Context(), g.url, streamBody).Body)
		require.NoError(t, err)
		_, _ = io.ReadAll(post(t, t.Context(), g.url, nonStream(streamBody)).Body)
	}
	assert.Equal(t, int64(1), conns.Load(), "40 sequential requests share one backend connection")
}

// T1-07: a failure after the first token ends the stream with an error
// event; a failure before it is a plain 502.
func TestBackendCrash(t *testing.T) {
	t.Run("after the first token", func(t *testing.T) {
		set := fastMock()
		set.CrashRatePermille, set.CrashAfterTokens = 1000, 2
		_, mockURL := startMock(t, set)
		g := startGateway(t, mockURL)

		resp := post(t, t.Context(), g.url, streamBody)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		data, err := sseData(resp.Body)
		require.NoError(t, err, "the gateway ends its own response cleanly")
		assert.Len(t, tokensOf(data), 2)
		require.NotEmpty(t, data)
		last := data[len(data)-1]
		assert.Equal(t, "stream_interrupted", gjson.Get(last, "error.code").Str, last)
		assert.NotContains(t, data, "[DONE]")
		assert.Equal(t, "failed_midstream", g.logLine(t, resp.Header.Get("X-Flowgate-Request-Id"))["outcome"])
	})

	t.Run("before the first token", func(t *testing.T) {
		set := fastMock()
		set.CrashRatePermille, set.CrashAfterTokens = 1000, 0
		_, mockURL := startMock(t, set)
		g := startGateway(t, mockURL)

		resp := post(t, t.Context(), g.url, streamBody)
		assert.Equal(t, http.StatusBadGateway, resp.StatusCode)
		assert.Equal(t, "upstream_error", gjson.GetBytes(must(io.ReadAll(resp.Body)), "error.code").Str)
		assert.Equal(t, "failed", g.logLine(t, resp.Header.Get("X-Flowgate-Request-Id"))["outcome"])
	})
}

// T1-08: a backend that goes silent is cut off after the stall timeout.
func TestStall(t *testing.T) {
	short := withConfig(func(cfg *Config) { cfg.StallTimeout = 100 * time.Millisecond })

	t.Run("after the first token", func(t *testing.T) {
		backend := fakeBackend(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		})
		g := startGateway(t, backend, short)

		began := time.Now()
		data, err := sseData(post(t, t.Context(), g.url, streamBody).Body)
		require.NoError(t, err)
		assert.Less(t, time.Since(began), 2*time.Second)
		assert.Equal(t, []string{"hi"}, tokensOf(data))
		assert.Equal(t, "upstream_timeout", gjson.Get(data[len(data)-1], "error.code").Str)
	})

	t.Run("before the first token", func(t *testing.T) {
		backend := fakeBackend(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		})
		g := startGateway(t, backend, short)

		resp := post(t, t.Context(), g.url, streamBody)
		assert.Equal(t, http.StatusBadGateway, resp.StatusCode)
		assert.Equal(t, "upstream_timeout", gjson.GetBytes(must(io.ReadAll(resp.Body)), "error.code").Str)
	})
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}
