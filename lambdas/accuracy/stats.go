package main

import (
	"fmt"
	"sort"
	"strconv"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// dbtFields are the columns export_route_stats.py copies from the dbt mart, in the order
// the Python API returned them. A column the mart left null is not stored, so it may be missing.
var dbtFields = []string{"service_days", "arrivals", "median_delay_s", "n_5m", "median_abs_err_5m_s",
	"p90_abs_err_5m_s", "share_within_60s_5m", "median_abs_err_10m_s"}

// hourRow is one hour of a route. route_stats holds two shapes: rows rebuilt by dbt
// (source = "dbt") and the arrival writer's running sums (n, sum_abs_err_5m).
type hourRow struct {
	Hour   int
	DBT    bool
	Built  *string
	Values map[string]float64 // dbt rows
	N      int                // running-sum rows
	Mean   float64
}

func (h hourRow) MarshalJSON() ([]byte, error) {
	// Hand-written so the keys come out in the same order as the Python API.
	b := []byte(`{"hour":` + strconv.Itoa(h.Hour))
	if !h.DBT {
		b = append(b, `,"n":`+strconv.Itoa(h.N)+`,"mean_abs_err_5m_s":`...)
		b = strconv.AppendFloat(b, h.Mean, 'f', -1, 64)
		return append(b, '}'), nil
	}
	b = append(b, `,"source":"dbt","built_at":`...)
	if h.Built == nil {
		b = append(b, "null"...)
	} else {
		b = strconv.AppendQuote(b, *h.Built)
	}
	for _, k := range dbtFields {
		if v, ok := h.Values[k]; ok {
			b = append(b, `,"`+k+`":`...)
			b = strconv.AppendFloat(b, v, 'f', -1, 64)
		}
	}
	return append(b, '}'), nil
}

func num(item map[string]types.AttributeValue, key string) (float64, bool, error) {
	av, ok := item[key]
	if !ok {
		return 0, false, nil
	}
	n, ok := av.(*types.AttributeValueMemberN)
	if !ok {
		return 0, false, fmt.Errorf("%s is not a number", key)
	}
	f, err := strconv.ParseFloat(n.Value, 64)
	return f, true, err
}

// round1 rounds to one decimal the way Python's round(x, 1) does: on the exact binary
// value, ties to even. math.Round(x*10)/10 gives 0.3 for 0.25 where Python gives 0.2.
func round1(x float64) float64 {
	f, _ := strconv.ParseFloat(strconv.FormatFloat(x, 'f', 1, 64), 64)
	return f
}

func toHourRow(item map[string]types.AttributeValue) (hourRow, error) {
	hour, ok, err := num(item, "hour")
	if err != nil || !ok {
		return hourRow{}, fmt.Errorf("row without a numeric hour: %v", err)
	}
	row := hourRow{Hour: int(hour)}
	if s, ok := item["source"].(*types.AttributeValueMemberS); ok && s.Value == "dbt" {
		row.DBT = true
		if b, ok := item["built_at"].(*types.AttributeValueMemberS); ok {
			row.Built = &b.Value
		}
		row.Values = make(map[string]float64, len(dbtFields))
		for _, k := range dbtFields {
			v, ok, err := num(item, k)
			if err != nil {
				return hourRow{}, err
			}
			if ok {
				row.Values[k] = v
			}
		}
		return row, nil
	}
	n, okN, err := num(item, "n")
	if err != nil {
		return hourRow{}, err
	}
	sum, okS, err := num(item, "sum_abs_err_5m")
	if err != nil {
		return hourRow{}, err
	}
	if !okN || !okS || n <= 0 {
		return hourRow{}, fmt.Errorf("hour %d: running-sum row without n or sum_abs_err_5m", row.Hour)
	}
	row.N = int(n)
	row.Mean = round1(sum / float64(int(n)))
	return row, nil
}

func toHourRows(items []map[string]types.AttributeValue) ([]hourRow, error) {
	rows := make([]hourRow, 0, len(items))
	for _, it := range items {
		r, err := toHourRow(it)
		if err != nil {
			return nil, err
		}
		rows = append(rows, r)
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Hour < rows[j].Hour })
	return rows, nil
}
