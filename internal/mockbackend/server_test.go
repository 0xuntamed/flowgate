package mockbackend

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/0xuntamed/flowgate/internal/backendmodel"
)

var update = flag.Bool("update", false, "rewrite golden files")

// fast settings: no time to first token and a 1 µs gap, so tests run quickly.
func fast() Settings {
	return Settings{
		Seed: 1, Models: []string{"mock-model"},
		DecodeTPS: 1_000_000, MaxConcurrentDecodes: 16,
		KVCapacityTokens: 65536, KVOverridePermille: -1,
		CompletionMin: 5, CompletionMax: 5,
		CrashAfterTokens: 2, SlowStartExtraMS: 300,
	}
}

func start(t *testing.T, set Settings) (*Server, string) {
	t.Helper()
	require.NoError(t, set.Validate())
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	clock := func() time.Time { return time.Unix(1_700_000_000, 0) }
	s := New(ctx, set, slog.New(slog.DiscardHandler), WithClock(clock))
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	return s, ts.URL
}

const chatBody = `{"model":"mock-model","messages":[{"role":"user","content":"Say hello to the gateway"}],` +
	`"stream":true,"stream_options":{"include_usage":true},"mock":{"completion_tokens":7}}`

func post(t *testing.T, ctx context.Context, url, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url+"/v1/chat/completions", strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

// events reads SSE data lines until the stream ends or breaks.
func events(r io.Reader) (data []string, err error) {
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		if d, ok := strings.CutPrefix(sc.Text(), "data: "); ok {
			data = append(data, d)
		}
	}
	return data, sc.Err()
}

func chunks(t *testing.T, data []string) []chunk {
	t.Helper()
	var cs []chunk
	for _, d := range data {
		if d == "[DONE]" {
			continue
		}
		var c chunk
		require.NoError(t, json.Unmarshal([]byte(d), &c), d)
		cs = append(cs, c)
	}
	return cs
}

func content(cs []chunk) []string {
	var out []string
	for _, c := range cs {
		if len(c.Choices) == 1 && c.Choices[0].Delta.Content != nil && c.Choices[0].Delta.Role == "" {
			out = append(out, *c.Choices[0].Delta.Content)
		}
	}
	return out
}

// T0-07: the SSE stream follows the OpenAI chunk format.
func TestStreamContract(t *testing.T) {
	_, url := start(t, fast())
	resp := post(t, t.Context(), url, chatBody)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "text/event-stream", resp.Header.Get("Content-Type"))

	data, err := events(resp.Body)
	require.NoError(t, err)
	require.Equal(t, "[DONE]", data[len(data)-1], "the stream ends with [DONE]")

	cs := chunks(t, data)
	for _, c := range cs {
		assert.Equal(t, "chat.completion.chunk", c.Object)
		assert.Equal(t, "mock-model", c.Model)
		assert.Equal(t, cs[0].ID, c.ID, "one id per completion")
	}
	assert.Equal(t, "assistant", cs[0].Choices[0].Delta.Role, "the first chunk carries the role")

	tokens := content(cs)
	require.Len(t, tokens, 7, "one token per chunk")
	plan := backendmodel.NewPlan(fast().behavior(), backendmodel.Request{Body: []byte(chatBody)})
	for i, tok := range tokens {
		assert.Equal(t, backendmodel.TokenText(plan.Seed, i), tok)
	}

	finish := cs[len(cs)-2]
	require.NotNil(t, finish.Choices[0].FinishReason)
	assert.Equal(t, "stop", *finish.Choices[0].FinishReason)

	last := cs[len(cs)-1]
	assert.Empty(t, last.Choices, "the usage chunk has no choices")
	prompt := backendmodel.CountPromptTokens([]string{"Say hello to the gateway"})
	assert.Equal(t, &usage{PromptTokens: prompt, CompletionTokens: 7, TotalTokens: prompt + 7}, last.Usage)
}

func TestStreamStopsAtMaxTokens(t *testing.T) {
	_, url := start(t, fast())
	body := strings.Replace(chatBody, `"stream":true`, `"stream":true,"max_tokens":3`, 1)
	cs := chunks(t, must(events(post(t, t.Context(), url, body).Body)))
	assert.Len(t, content(cs), 3)
	assert.Equal(t, "length", *cs[len(cs)-2].Choices[0].FinishReason)
	assert.Equal(t, 3, cs[len(cs)-1].Usage.CompletionTokens)
}

func TestNonStreamContract(t *testing.T) {
	_, url := start(t, fast())
	body := strings.Replace(chatBody, `"stream":true`, `"stream":false`, 1)
	resp := post(t, t.Context(), url, body)
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var c completion
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&c))
	assert.Equal(t, "chat.completion", c.Object)
	assert.Equal(t, "stop", c.Choices[0].FinishReason)
	assert.Equal(t, "assistant", c.Choices[0].Message.Role)
	assert.Equal(t, 7, c.Usage.CompletionTokens)

	plan := backendmodel.NewPlan(fast().behavior(), backendmodel.Request{Body: []byte(body)})
	var want strings.Builder
	for i := range 7 {
		want.WriteString(backendmodel.TokenText(plan.Seed, i))
	}
	assert.Equal(t, want.String(), c.Choices[0].Message.Content)
}

// T0-05: the same seed and request give byte-identical streams, and match the
// golden file.
func TestStreamIsDeterministic(t *testing.T) {
	_, url := start(t, fast())
	first, err := io.ReadAll(post(t, t.Context(), url, chatBody).Body)
	require.NoError(t, err)
	second, err := io.ReadAll(post(t, t.Context(), url, chatBody).Body)
	require.NoError(t, err)
	assert.Equal(t, string(first), string(second))

	golden := filepath.Join("..", "..", "testdata", "golden", "mock", "stream.sse")
	if *update {
		require.NoError(t, os.WriteFile(golden, first, 0o644))
	}
	want, err := os.ReadFile(golden)
	require.NoError(t, err, "run go test ./internal/mockbackend -update to create it")
	assert.Equal(t, string(want), string(first), "golden stream changed")

	other := fast()
	other.Seed = 2
	_, url2 := start(t, other)
	third, err := io.ReadAll(post(t, t.Context(), url2, chatBody).Body)
	require.NoError(t, err)
	assert.NotEqual(t, string(first), string(third), "a different seed gives a different stream")
}

func TestRejectsBadRequests(t *testing.T) {
	_, url := start(t, fast())
	cases := []struct {
		name, body string
		status     int
		code       string
	}{
		{"bad json", `{`, http.StatusBadRequest, ""},
		{"unknown model", `{"model":"nope","messages":[{"role":"user","content":"hi"}]}`, http.StatusNotFound, "model_not_found"},
		{"no messages", `{"model":"mock-model","messages":[]}`, http.StatusBadRequest, ""},
		{"bad content", `{"model":"mock-model","messages":[{"role":"user","content":7}]}`, http.StatusBadRequest, ""},
		{"zero max tokens", `{"model":"mock-model","messages":[{"role":"user","content":"hi"}],"max_tokens":0}`, http.StatusBadRequest, ""},
		{"too large", `{"model":"mock-model","pad":"` + strings.Repeat("x", maxBodyBytes) + `"}`, http.StatusRequestEntityTooLarge, "request_too_large"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			resp := post(t, t.Context(), url, c.body)
			assert.Equal(t, c.status, resp.StatusCode)
			var e struct {
				Error struct{ Message, Type, Code string }
			}
			require.NoError(t, json.NewDecoder(resp.Body).Decode(&e), "OpenAI error format")
			assert.NotEmpty(t, e.Error.Message)
			assert.Equal(t, "invalid_request_error", e.Error.Type)
			assert.Equal(t, c.code, e.Error.Code)
		})
	}
}

func TestContentParts(t *testing.T) {
	_, url := start(t, fast())
	body := `{"model":"mock-model","messages":[{"role":"user","content":[{"type":"text","text":"hello"},{"type":"image_url"}]}],"stream":false}`
	resp := post(t, t.Context(), url, body)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var c completion
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&c))
	assert.Equal(t, backendmodel.CountPromptTokens([]string{"hello"}), c.Usage.PromptTokens)
}

// T0-06: injected faults at the HTTP level.
func TestFaultError(t *testing.T) {
	set := fast()
	set.ErrorRatePermille = 1000
	_, url := start(t, set)
	resp := post(t, t.Context(), url, chatBody)
	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	assert.Contains(t, string(must(io.ReadAll(resp.Body))), `"type":"server_error"`)
}

func TestFaultOutage(t *testing.T) {
	set := fast()
	set.Outage = true
	_, url := start(t, set)
	assert.Equal(t, http.StatusServiceUnavailable, post(t, t.Context(), url, chatBody).StatusCode)
	resp, err := http.Get(url + "/health")
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
}

func TestFaultCrashDropsTheConnection(t *testing.T) {
	set := fast()
	set.CrashRatePermille = 1000
	_, url := start(t, set)
	data, err := events(post(t, t.Context(), url, chatBody).Body)
	assert.Error(t, err, "the connection breaks")
	assert.NotContains(t, data, "[DONE]")
	assert.Len(t, content(chunks(t, data)), 2, "exactly CrashAfterTokens tokens arrive")
}

func TestFaultOmitUsage(t *testing.T) {
	set := fast()
	set.OmitUsage = true
	_, url := start(t, set)
	for _, c := range chunks(t, must(events(post(t, t.Context(), url, chatBody).Body))) {
		assert.Nil(t, c.Usage)
	}
}

func TestFaultSlowStart(t *testing.T) {
	set := fast()
	set.SlowStartRatePermille, set.SlowStartExtraMS = 1000, 300
	_, url := start(t, set)
	began := time.Now()
	resp := post(t, t.Context(), url, chatBody)
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() && !strings.Contains(sc.Text(), `"content"`) {
	}
	require.NoError(t, sc.Err())
	assert.GreaterOrEqual(t, time.Since(began), 300*time.Millisecond, "first token is late")
}

// T0-09: a client that leaves frees its slot within 100 ms, and a waiting
// request takes the slot.
func TestClientDisconnectFreesTheSlot(t *testing.T) {
	set := fast()
	set.DecodeTPS, set.MaxConcurrentDecodes = 10, 1 // a token every 100 ms
	s, url := start(t, set)
	long := strings.Replace(chatBody, `"completion_tokens":7`, `"completion_tokens":1000`, 1)

	ctx, leave := context.WithCancel(t.Context())
	first := post(t, ctx, url, long)
	firstLine(t, first.Body)

	second := post(t, t.Context(), url, chatBody) // waits for the slot
	require.Eventually(t, func() bool { return s.driver.waiting.Load() == 1 }, time.Second, time.Millisecond)

	leave()
	left := time.Now()
	require.Eventually(t, func() bool { return s.ActiveStreams() == 1 }, time.Second, time.Millisecond)
	assert.Less(t, time.Since(left), 100*time.Millisecond, "the handler ends within 100 ms (NFR-05)")

	data, err := events(second.Body)
	require.NoError(t, err)
	assert.Equal(t, "[DONE]", data[len(data)-1], "the waiting request got the slot")
	require.Eventually(t, func() bool { return s.ActiveStreams() == 0 }, time.Second, time.Millisecond)
	assert.Equal(t, int64(0), s.driver.running.Load())
}

// firstLine blocks until the stream sends its first content chunk.
func firstLine(t *testing.T, r io.Reader) {
	t.Helper()
	br := bufio.NewReader(r)
	for {
		line, err := br.ReadString('\n')
		require.NoError(t, err)
		if strings.Contains(line, `"content":"`) && !strings.Contains(line, `"role"`) {
			return
		}
	}
}

// T0-11: /metrics reports the engine state with vLLM's names.
func TestMetrics(t *testing.T) {
	set := fast()
	set.DecodeTPS, set.MaxConcurrentDecodes, set.KVOverridePermille = 10, 1, 900
	_, url := start(t, set)
	long := strings.Replace(chatBody, `"completion_tokens":7`, `"completion_tokens":1000`, 1)

	firstLine(t, post(t, t.Context(), url, long).Body)
	_ = post(t, t.Context(), url, long)

	scrape := func() string {
		resp, err := http.Get(url + "/metrics")
		require.NoError(t, err)
		defer resp.Body.Close()
		return string(must(io.ReadAll(resp.Body)))
	}
	require.Eventually(t, func() bool {
		return strings.Contains(scrape(), `vllm:num_requests_waiting{model_name="mock-model"} 1`)
	}, time.Second, 5*time.Millisecond)
	body := scrape()
	assert.Contains(t, body, `vllm:num_requests_running{model_name="mock-model"} 1`)
	assert.Contains(t, body, `vllm:kv_cache_usage_perc{model_name="mock-model"} 0.9`)
	assert.Contains(t, body, `mock_active_streams 2`)
}

// T0-12: settings change at runtime and are validated.
func TestRuntimeConfig(t *testing.T) {
	_, url := start(t, fast())
	put := func(body string) *http.Response {
		req, err := http.NewRequest(http.MethodPut, url+"/_mock/config", strings.NewReader(body))
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		t.Cleanup(func() { resp.Body.Close() })
		return resp
	}

	assert.Equal(t, http.StatusBadRequest, put(`{"decode_tps":0}`).StatusCode)
	assert.Equal(t, http.StatusBadRequest, put(`{"no_such_setting":1}`).StatusCode)
	assert.Equal(t, http.StatusOK, put(`{"outage":true,"seed":9}`).StatusCode)
	assert.Equal(t, http.StatusServiceUnavailable, post(t, t.Context(), url, chatBody).StatusCode)

	resp, err := http.Get(url + "/_mock/config")
	require.NoError(t, err)
	defer resp.Body.Close()
	var got Settings
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&got))
	assert.True(t, got.Outage)
	assert.Equal(t, uint64(9), got.Seed)
	assert.Equal(t, 1_000_000, int(got.DecodeTPS), "other settings are kept")
}

func TestModels(t *testing.T) {
	set := fast()
	set.Models = []string{"model-v1", "model-v2"}
	_, url := start(t, set)
	resp, err := http.Get(url + "/v1/models")
	require.NoError(t, err)
	defer resp.Body.Close()
	var list struct {
		Data []struct{ ID string }
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&list))
	var ids []string
	for _, m := range list.Data {
		ids = append(ids, m.ID)
	}
	assert.Equal(t, []string{"model-v1", "model-v2"}, ids)
}

// T0-10: in real time, a stream decodes at the configured rate. 100 tokens at
// 100 tokens per second: 99 gaps of 10 ms, measured from the first token to
// the last.
func TestRealTimeRate(t *testing.T) {
	if testing.Short() {
		t.Skip("real-time test")
	}
	set := fast()
	set.DecodeTPS = 100
	_, url := start(t, set)
	body := strings.Replace(chatBody, `"completion_tokens":7`, `"completion_tokens":100`, 1)

	resp := post(t, t.Context(), url, body)
	br := bufio.NewReader(resp.Body)
	var at []time.Time
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			break
		}
		if strings.Contains(line, `"content":"`) && !strings.Contains(line, `"role"`) {
			at = append(at, time.Now())
		}
	}
	require.Len(t, at, 100)

	total := at[99].Sub(at[0])
	assert.InDelta(t, 990*time.Millisecond, total, float64(99*time.Millisecond), "within ±10%%, got %v", total)

	gaps := make([]time.Duration, 0, 99)
	for i := 1; i < len(at); i++ {
		gaps = append(gaps, at[i].Sub(at[i-1]))
	}
	slices.Sort(gaps)
	t.Logf("decode 100 tokens at 100 tok/s: first-to-last %v, gap p50 %v, p99 %v, max %v",
		total, gaps[len(gaps)/2], gaps[len(gaps)*99/100], gaps[len(gaps)-1])
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}
