package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type item = map[string]types.AttributeValue

func n(v string) types.AttributeValue { return &types.AttributeValueMemberN{Value: v} }
func s(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} }

// fakeDB serves pages of items and records what it was asked.
type fakeDB struct {
	pages [][]item
	err   error
	calls []*dynamodb.QueryInput
}

func (f *fakeDB) Query(_ context.Context, in *dynamodb.QueryInput, _ ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	cp := *in
	f.calls = append(f.calls, &cp)
	if f.err != nil {
		return nil, f.err
	}
	i := len(f.calls) - 1
	out := &dynamodb.QueryOutput{Items: f.pages[i]}
	if i < len(f.pages)-1 {
		out.LastEvaluatedKey = item{"route_id": s("99"), "hour": n("1")}
	}
	return out, nil
}

func newTestApp(db querier) (*app, *bytes.Buffer) {
	var logs bytes.Buffer
	return &app{db: db, table: "route_stats", log: slog.New(slog.NewJSONHandler(&logs, nil))}, &logs
}

func get(routeID string) events.APIGatewayV2HTTPRequest {
	req := events.APIGatewayV2HTTPRequest{RawPath: "/routes/" + routeID + "/accuracy", PathParameters: map[string]string{"route_id": routeID}}
	req.RequestContext.HTTP.Method = "GET"
	return req
}

func body(t *testing.T, r events.APIGatewayV2HTTPResponse) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(r.Body), &m); err != nil {
		t.Fatalf("body is not JSON: %v: %s", err, r.Body)
	}
	return m
}

func TestRunningSumRowMatchesPythonAPI(t *testing.T) {
	// Same row as tests/test_writer_and_api.py::test_accuracy_api: one arrival, 120 s off.
	db := &fakeDB{pages: [][]item{{{"route_id": s("99"), "hour": n("8"), "n": n("1"), "sum_abs_err_5m": n("120")}}}}
	a, _ := newTestApp(db)
	r, _ := a.handle(context.Background(), get("99"))
	if r.StatusCode != 200 {
		t.Fatalf("status %d", r.StatusCode)
	}
	want := `{"route_id":"99","by_hour":[{"hour":8,"n":1,"mean_abs_err_5m_s":120}]}`
	if r.Body != want {
		t.Fatalf("got %s\nwant %s", r.Body, want)
	}
	if got := *db.calls[0].KeyConditionExpression; got != "route_id = :r" {
		t.Fatalf("key condition %q", got)
	}
}

func TestDBTRowKeepsFieldOrderAndSkipsNullColumns(t *testing.T) {
	db := &fakeDB{pages: [][]item{{{
		"route_id": s("99"), "hour": n("8"), "source": s("dbt"), "built_at": s("2026-12-08T09:00:00+00:00"),
		"service_days": n("7"), "arrivals": n("410"), "median_delay_s": n("75"), "n_5m": n("320"),
		"median_abs_err_5m_s": n("44"), "p90_abs_err_5m_s": n("104"), "share_within_60s_5m": n("0.62"),
		// median_abs_err_10m_s was null in the mart, so the export left it out
	}}}}
	a, _ := newTestApp(db)
	r, _ := a.handle(context.Background(), get("99"))
	want := `{"route_id":"99","by_hour":[{"hour":8,"source":"dbt","built_at":"2026-12-08T09:00:00+00:00",` +
		`"service_days":7,"arrivals":410,"median_delay_s":75,"n_5m":320,"median_abs_err_5m_s":44,` +
		`"p90_abs_err_5m_s":104,"share_within_60s_5m":0.62}]}`
	if r.Body != want {
		t.Fatalf("got %s\nwant %s", r.Body, want)
	}
}

func TestHoursSortedAcrossPages(t *testing.T) {
	db := &fakeDB{pages: [][]item{
		{{"hour": n("17"), "n": n("2"), "sum_abs_err_5m": n("90")}},
		{{"hour": n("6"), "n": n("3"), "sum_abs_err_5m": n("100")}},
	}}
	a, _ := newTestApp(db)
	r, _ := a.handle(context.Background(), get("99"))
	if len(db.calls) != 2 || db.calls[1].ExclusiveStartKey == nil {
		t.Fatalf("second page not requested with the start key: %d calls", len(db.calls))
	}
	hours := body(t, r)["by_hour"].([]any)
	if h0 := hours[0].(map[string]any); h0["hour"].(float64) != 6 || h0["mean_abs_err_5m_s"].(float64) != 33.3 {
		t.Fatalf("first hour %v", h0)
	}
}

func TestRound1MatchesPythonTies(t *testing.T) {
	// Python: round(0.25, 1) == 0.2, round(0.35, 1) == 0.3 (0.35 is stored just below),
	// round(2.675, 1) == 2.7, round(100/3, 1) == 33.3
	for in, want := range map[float64]float64{0.25: 0.2, 0.35: 0.3, 2.675: 2.7, 100.0 / 3: 33.3, 45: 45} {
		if got := round1(in); got != want {
			t.Errorf("round1(%v) = %v, want %v", in, got, want)
		}
	}
}

func TestUnknownRouteIsEmptyList(t *testing.T) {
	a, _ := newTestApp(&fakeDB{pages: [][]item{{}}})
	r, _ := a.handle(context.Background(), get("404"))
	if r.StatusCode != 200 || r.Body != `{"route_id":"404","by_hour":[]}` {
		t.Fatalf("got %d %s", r.StatusCode, r.Body)
	}
}

func TestBadRouteIDNeverQueries(t *testing.T) {
	for _, id := range []string{"", "99;drop", strings.Repeat("9", 33), "../x"} {
		db := &fakeDB{}
		a, _ := newTestApp(db)
		r, _ := a.handle(context.Background(), get(id))
		if r.StatusCode != 400 || len(db.calls) != 0 {
			t.Errorf("%q: status %d, %d queries", id, r.StatusCode, len(db.calls))
		}
	}
}

func TestPostRejected(t *testing.T) {
	a, _ := newTestApp(&fakeDB{})
	req := get("99")
	req.RequestContext.HTTP.Method = "POST"
	if r, _ := a.handle(context.Background(), req); r.StatusCode != 405 {
		t.Fatalf("status %d", r.StatusCode)
	}
}

func TestDynamoErrorIs500AndLoggedOnceAsError(t *testing.T) {
	a, logs := newTestApp(&fakeDB{err: errors.New("ProvisionedThroughputExceededException")})
	r, _ := a.handle(context.Background(), get("99"))
	if r.StatusCode != 500 {
		t.Fatalf("status %d", r.StatusCode)
	}
	if strings.Contains(r.Body, "Provisioned") {
		t.Fatalf("internal error leaked to the client: %s", r.Body)
	}
	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("want one log line per request, got %d: %s", len(lines), logs.String())
	}
	var l map[string]any
	_ = json.Unmarshal([]byte(lines[0]), &l)
	if l["level"] != "ERROR" || l["status"].(float64) != 500 || !strings.Contains(l["err"].(string), "Provisioned") {
		t.Fatalf("log line %v", l)
	}
}

func TestCorruptRowIs500NotPanic(t *testing.T) {
	for name, it := range map[string]item{
		"no hour":     {"n": n("1"), "sum_abs_err_5m": n("5")},
		"n is string": {"hour": n("8"), "n": s("one"), "sum_abs_err_5m": n("5")},
		"n is zero":   {"hour": n("8"), "n": n("0"), "sum_abs_err_5m": n("0")},
	} {
		a, _ := newTestApp(&fakeDB{pages: [][]item{{it}}})
		if r, _ := a.handle(context.Background(), get("99")); r.StatusCode != 500 {
			t.Errorf("%s: status %d", name, r.StatusCode)
		}
	}
}

func TestSuccessLogLine(t *testing.T) {
	a, logs := newTestApp(&fakeDB{pages: [][]item{{{"hour": n("8"), "n": n("1"), "sum_abs_err_5m": n("120")}}}})
	a.handle(context.Background(), get("99"))
	var l map[string]any
	if err := json.Unmarshal(logs.Bytes(), &l); err != nil {
		t.Fatal(err)
	}
	if l["level"] != "INFO" || l["route_id"] != "99" || l["hours"].(float64) != 1 {
		t.Fatalf("log line %v", l)
	}
	if _, ok := l["ms"].(float64); !ok {
		t.Fatalf("no ms field: %v", l)
	}
}
