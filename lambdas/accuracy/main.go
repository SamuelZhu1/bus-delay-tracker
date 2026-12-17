// Accuracy API: GET /routes/{route_id}/accuracy on an API Gateway HTTP API (payload 2.0).
// Reads one route's rows from DynamoDB route_stats and returns how far off TransLink's
// 5-minute predictions run, hour by hour. Go port of busdelay/lambdas/api.py's accuracy
// route; the response body is the same.
package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"regexp"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-lambda-go/lambda"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// GTFS route ids are short tokens; anything else is rejected before it reaches DynamoDB.
var routeIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,32}$`)

// querier is the one DynamoDB call the handler makes, so tests can swap in a fake.
type querier interface {
	Query(ctx context.Context, in *dynamodb.QueryInput, optFns ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
}

type app struct {
	db    querier
	table string
	log   *slog.Logger
}

type accuracyBody struct {
	RouteID string    `json:"route_id"`
	ByHour  []hourRow `json:"by_hour"`
}

func resp(code int, body any) events.APIGatewayV2HTTPResponse {
	b, _ := json.Marshal(body)
	return events.APIGatewayV2HTTPResponse{StatusCode: code, Headers: map[string]string{"content-type": "application/json"}, Body: string(b)}
}

// routeItems reads every row of one route, following LastEvaluatedKey. A route has at most
// 24 rows today, so this is one page, but a bigger item or a new sort key would split it.
func (a *app) routeItems(ctx context.Context, routeID string) ([]map[string]types.AttributeValue, error) {
	in := &dynamodb.QueryInput{
		TableName:                 aws.String(a.table),
		KeyConditionExpression:    aws.String("route_id = :r"),
		ExpressionAttributeValues: map[string]types.AttributeValue{":r": &types.AttributeValueMemberS{Value: routeID}},
	}
	var items []map[string]types.AttributeValue
	for {
		out, err := a.db.Query(ctx, in)
		if err != nil {
			return nil, err
		}
		items = append(items, out.Items...)
		if len(out.LastEvaluatedKey) == 0 {
			return items, nil
		}
		in.ExclusiveStartKey = out.LastEvaluatedKey
	}
}

func (a *app) handle(ctx context.Context, req events.APIGatewayV2HTTPRequest) (events.APIGatewayV2HTTPResponse, error) {
	start := time.Now()
	routeID := req.PathParameters["route_id"]
	status, hours, errMsg := 200, 0, ""
	// One JSON line per request; the CloudWatch metric filters in infra/modules/api read
	// level, status and ms from it.
	defer func() {
		lvl := slog.LevelInfo
		if status >= 500 {
			lvl = slog.LevelError
		}
		attrs := []any{"route_id", routeID, "status", status, "hours", hours,
			"ms", float64(time.Since(start).Microseconds()) / 1000}
		if errMsg != "" {
			attrs = append(attrs, "err", errMsg)
		}
		a.log.Log(ctx, lvl, "request", attrs...)
	}()

	if req.RequestContext.HTTP.Method != "" && req.RequestContext.HTTP.Method != "GET" {
		status = 405
		return resp(status, map[string]string{"error": "GET only"}), nil
	}
	if !routeIDPattern.MatchString(routeID) {
		status = 400
		return resp(status, map[string]string{"error": "bad route_id"}), nil
	}
	items, err := a.routeItems(ctx, routeID)
	if err != nil {
		status = 500
		errMsg = "dynamodb query: " + err.Error()
		return resp(status, map[string]string{"error": "could not read route stats"}), nil
	}
	rows, err := toHourRows(items)
	if err != nil {
		status = 500
		errMsg = "bad row: " + err.Error()
		return resp(status, map[string]string{"error": "bad route stats row"}), nil
	}
	hours = len(rows)
	return resp(status, accuracyBody{RouteID: routeID, ByHour: rows}), nil
}

func newApp(ctx context.Context) (*app, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, err
	}
	db := dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) {
		// DynamoDB Local or moto for tests and the local benchmark.
		if ep := os.Getenv("DYNAMODB_ENDPOINT"); ep != "" {
			o.BaseEndpoint = aws.String(ep)
		}
	})
	table := os.Getenv("TABLE_ROUTE_STATS")
	if table == "" {
		table = "route_stats"
	}
	return &app{db: db, table: table, log: slog.New(slog.NewJSONHandler(os.Stdout, nil))}, nil
}

func main() {
	// Built once per execution environment (the cold start), reused by every warm request.
	a, err := newApp(context.Background())
	if err != nil {
		slog.Error("init failed", "err", err.Error())
		os.Exit(1)
	}
	lambda.Start(a.handle)
}
