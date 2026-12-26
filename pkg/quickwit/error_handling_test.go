package quickwit

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"
	es "github.com/quickwit-oss/quickwit-datasource/pkg/quickwit/client"
	"github.com/quickwit-oss/quickwit-datasource/pkg/quickwit/simplejson"
	"github.com/stretchr/testify/require"
)

func TestErrorAvgMissingField(t *testing.T) {
	query := []byte(`
	[
		{
			"refId": "A",
			"metrics": [
			{ "type": "avg", "id": "1" }
			],
			"bucketAggs": [
			{ "type": "date_histogram", "field": "@timestamp", "id": "2" }
			]
		}
	]
	`)

	response := []byte(`
	{
		"error": {
		  "reason": "Required one of fields [field, script], but none were specified. ",
		  "root_cause": [
			{
			  "reason": "Required one of fields [field, script], but none were specified. ",
			  "type": "illegal_argument_exception"
			}
		  ],
		  "type": "illegal_argument_exception"
		},
		"status": 400
	  }
	`)

	configuredFields := es.ConfiguredFields{
		TimeOutputFormat: Rfc3339,
		TimeField:        "testtime",
		LogMessageField:  "line",
		LogLevelField:    "lvl",
	}

	result, err := queryDataTestWithResponseCode(query, 400, response, configuredFields)
	require.Nil(t, err)
	require.Contains(t, result.response.Responses["A"].Error.Error(), "\"status\":400")
}

func TestErrorAvgMissingFieldNoDetailedErrors(t *testing.T) {
	query := []byte(`
	[
		{
			"refId": "A",
			"metrics": [
			{ "type": "avg", "id": "1" }
			],
			"bucketAggs": [
			{ "type": "date_histogram", "field": "@timestamp", "id": "2" }
			]
		}
	]
	`)

	// you can receive such an error if you configure elastic with:
	// http.detailed_errors.enabled=false
	response := []byte(`
	{ "error": "No ElasticsearchException found", "status": 400 }
	`)

	configuredFields := es.ConfiguredFields{
		TimeOutputFormat: Rfc3339,
		TimeField:        "testtime",
		LogMessageField:  "line",
		LogLevelField:    "lvl",
	}

	result, err := queryDataTestWithResponseCode(query, 400, response, configuredFields)
	require.Nil(t, err)
	require.Contains(t, result.response.Responses["A"].Error.Error(), "\"status\":400")
}

func TestErrorTooManyDateHistogramBuckets(t *testing.T) {
	query := []byte(`
	[
		{
			"refId": "A",
			"metrics": [
			{ "type": "count", "id": "1" }
			],
			"bucketAggs": [
			{ "type": "date_histogram", "field": "@timestamp", "settings": { "interval": "10s" }, "id": "2" }
			]
		}
	]
	`)

	response := []byte(`
	{
		"responses": [
			{
				"error": {
					"caused_by": {
						"max_buckets": 65536,
						"reason": "Trying to create too many buckets. Must be less than or equal to: [65536].",
						"type": "too_many_buckets_exception"
					},
					"reason": "",
					"root_cause": [],
					"type": "search_phase_execution_exception"
				},
				"status": 503
			}
		]
	}
	`)

	configuredFields := es.ConfiguredFields{
		TimeOutputFormat: Rfc3339,
		TimeField:        "testtime",
		LogMessageField:  "line",
		LogLevelField:    "lvl",
	}
	result, err := queryDataTestWithResponseCode(query, 200, response, configuredFields)
	require.NoError(t, err)

	require.Len(t, result.response.Responses, 1)

	dataResponse, ok := result.response.Responses["A"]

	require.True(t, ok)
	require.Len(t, dataResponse.Frames, 0)
	require.ErrorContains(t, dataResponse.Error, "Trying to create too many buckets. Must be less than or equal to: [65536].")
}

func TestNonElasticError(t *testing.T) {
	query := []byte(`
	[
		{
			"refId": "A",
			"metrics": [
			{ "type": "count", "id": "1" }
			],
			"bucketAggs": [
			{ "type": "date_histogram", "field": "@timestamp", "settings": { "interval": "10s" }, "id": "2" }
			]
		}
	]
	`)

	// this scenario is about an error-message that does not come directly from elastic,
	// but from a middleware/proxy server that for example reports that it is forbidden
	// to access the database for some reason.
	response := []byte(`Access to the database is forbidden`)

	configuredFields := es.ConfiguredFields{
		TimeOutputFormat: Rfc3339,
		TimeField:        "testtime",
		LogMessageField:  "line",
		LogLevelField:    "lvl",
	}

	result, err := queryDataTestWithResponseCode(query, 403, response, configuredFields)
	require.Nil(t, err)
	require.Contains(t, result.response.Responses["A"].Error.Error(), "\"status\":403")
}

func TestTimeoutReturnsAnErrorForEachQuery(t *testing.T) {
	queries, err := newFlowTestQueries([]byte(`
	[
		{"refId": "A", "metrics": [{ "type": "count", "id": "1" }], "bucketAggs": [{ "type": "date_histogram", "field": "@timestamp", "id": "2" }]},
		{"refId": "B", "metrics": [{ "type": "count", "id": "1" }], "bucketAggs": [{ "type": "date_histogram", "field": "@timestamp", "id": "2" }]}
	]
	`))
	require.NoError(t, err)

	dsInfo := newFlowTestDsInfo(nil, 200, es.ConfiguredFields{TimeField: "testtime", TimeOutputFormat: Rfc3339}, func(req *http.Request) error {
		<-req.Context().Done()
		return req.Context().Err()
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	response, err := queryData(ctx, queries, dsInfo)
	require.NoError(t, err)
	require.Len(t, response.Responses, 2)
	for _, refID := range []string{"A", "B"} {
		require.ErrorContains(t, response.Responses[refID].Error, "context deadline exceeded")
	}
}

func TestFailedInitializationReturnsAnErrorForEachQuery(t *testing.T) {
	ready := make(chan es.ReadyStatus, 1)
	ready <- es.ReadyStatus{IsReady: false, Err: context.DeadlineExceeded}
	ds := &QuickwitDatasource{dsInfo: es.DatasourceInfo{ReadyStatus: ready}}

	response, err := ds.QueryData(context.Background(), &backend.QueryDataRequest{Queries: []backend.DataQuery{{RefID: "A"}, {RefID: "B"}}})
	require.NoError(t, err)
	require.Len(t, response.Responses, 2)
	for _, refID := range []string{"A", "B"} {
		require.ErrorContains(t, response.Responses[refID].Error, "Datasource initialization failed")
	}
}

func TestMissingOrUnreadableResultReturnsAnErrorForItsQuery(t *testing.T) {
	good := json.RawMessage(`{"aggregations":{"2":{"buckets":[{"key":1000,"doc_count":5}]}}}`)
	bad := json.RawMessage(`[]`)
	var targets []*Query
	for _, refID := range []string{"A", "B", "C", "D"} {
		targets = append(targets, &Query{
			RefID:      refID,
			Metrics:    []*MetricAgg{{ID: "1", Type: "count"}},
			BucketAggs: []*BucketAgg{{ID: "2", Type: "date_histogram", Field: "ts", Settings: simplejson.New()}},
		})
	}

	result, err := parseResponse([]*json.RawMessage{&good, &bad, nil}, targets, es.ConfiguredFields{}, &es.DatasourceInfo{})

	require.NoError(t, err)
	require.Len(t, result.Responses, 4)
	require.NoError(t, result.Responses["A"].Error)
	require.Len(t, result.Responses["A"].Frames, 1)
	require.ErrorContains(t, result.Responses["B"].Error, "decode")
	require.ErrorContains(t, result.Responses["C"].Error, "no result")
	require.ErrorContains(t, result.Responses["D"].Error, "no result")
}
