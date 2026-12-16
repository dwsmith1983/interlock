package trigger

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	neturl "net/url"
	"os"
	"strings"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// ExecuteAirflow triggers an Airflow DAG run whose dag_run_id is the run ID
// and returns metadata with the dag_run_id. A 409 means a DAG run with that ID
// exists, so a second start of the same run counts as launched.
func ExecuteAirflow(ctx context.Context, cfg *types.AirflowTriggerConfig) (map[string]interface{}, error) {
	if cfg.URL == "" {
		return nil, fmt.Errorf("airflow trigger: url is required")
	}
	if cfg.DagID == "" {
		return nil, fmt.Errorf("airflow trigger: dagID is required")
	}

	apiVersion := cfg.APIVersion
	if apiVersion == 0 {
		apiVersion = 2
	}
	url, err := dagRunsURL(cfg.URL, cfg.DagID, apiVersion)
	if err != nil {
		return nil, fmt.Errorf("airflow trigger: %w", err)
	}
	if cfg.Run.RunID == "" {
		return nil, fmt.Errorf("airflow trigger: run ID is required for the dag_run_id")
	}

	payload := map[string]interface{}{"dag_run_id": cfg.Run.RunID}
	if apiVersion == 3 {
		// Airflow 3 requires the key. Null lets Airflow pick the date, as the
		// v1 call does with no execution_date.
		payload["logical_date"] = nil
	}
	if cfg.Body != "" {
		var conf interface{}
		// The decoder error is not wrapped: it can quote a character of an
		// expanded INTERLOCK_ value, such as a token.
		if json.Unmarshal([]byte(expandRunBody(cfg.Body, cfg.BodyGenerated, cfg.Run)), &conf) != nil {
			return nil, errors.New("airflow trigger: body is not valid JSON after variable expansion")
		}
		payload["conf"] = conf
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("airflow trigger: marshaling payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("airflow trigger: creating request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	// Env only: CheckAirflowStatus re-sends these headers with no run identity.
	for k, v := range cfg.Headers {
		req.Header.Set(k, os.Expand(v, safeEnvLookup))
	}

	resp, err := resolveHTTPClient(cfg.Timeout).Do(req)
	if err != nil {
		return nil, fmt.Errorf("airflow trigger: request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	meta := map[string]interface{}{
		"airflow_dag_run_id":  cfg.Run.RunID,
		"airflow_dag_id":      cfg.DagID,
		"airflow_url":         cfg.URL,
		"airflow_api_version": apiVersion,
	}
	if resp.StatusCode == http.StatusConflict {
		return meta, nil
	}

	respBody, err := readBounded(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("airflow trigger: reading response: %w", err)
	}

	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("airflow trigger: %s", failedStatus(resp, respBody, secretValues(cfg.Headers, cfg.Body)))
	}

	var result map[string]interface{}
	if err := json.Unmarshal(respBody, &result); err != nil {
		return nil, fmt.Errorf("airflow trigger: parsing response: %w", err)
	}

	dagRunID, _ := result["dag_run_id"].(string)
	if dagRunID == "" {
		return nil, fmt.Errorf("airflow trigger: response missing dag_run_id")
	}
	meta["airflow_dag_run_id"] = dagRunID
	return meta, nil
}

// dagRunsURL is the DAG runs collection of dagID on the REST API of Airflow
// apiVersion: /api/v1 for Airflow 2, /api/v2 for Airflow 3.
func dagRunsURL(baseURL, dagID string, apiVersion int) (string, error) {
	var api string
	switch apiVersion {
	case 2:
		api = "/api/v1"
	case 3:
		api = "/api/v2"
	default:
		return "", fmt.Errorf("unsupported apiVersion %d", apiVersion)
	}
	segment, err := pathSegment("dag id", dagID)
	if err != nil {
		return "", err
	}
	return strings.TrimRight(baseURL, "/") + api + "/dags/" + segment + "/dagRuns", nil
}

// pathSegment escapes id as one URL path segment, so a /, ? or # in it stays
// part of the id. An id of . or .. is refused: escaping leaves it a dot
// segment, which a server or proxy may resolve.
func pathSegment(name, id string) (string, error) {
	if id == "." || id == ".." {
		return "", fmt.Errorf("%s %q is not a valid path segment", name, id)
	}
	return neturl.PathEscape(id), nil
}

// CheckAirflowStatus polls the status of an Airflow DAG run with client, on
// the REST API of Airflow apiVersion (2 or 3).
// Returns the state string: "queued", "running", "success", "failed".
func CheckAirflowStatus(ctx context.Context, airflowURL, dagID, dagRunID string, apiVersion int, headers map[string]string, client *http.Client) (string, error) {
	runsURL, err := dagRunsURL(airflowURL, dagID, apiVersion)
	if err != nil {
		return "", fmt.Errorf("airflow status: %w", err)
	}
	runSegment, err := pathSegment("dag run id", dagRunID)
	if err != nil {
		return "", fmt.Errorf("airflow status: %w", err)
	}
	url := runsURL + "/" + runSegment

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return "", fmt.Errorf("airflow status: creating request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, os.Expand(v, safeEnvLookup))
	}

	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("airflow status: request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	respBody, err := readBounded(resp.Body)
	if err != nil {
		return "", fmt.Errorf("airflow status: reading response: %w", err)
	}

	if resp.StatusCode >= 300 {
		return "", fmt.Errorf("airflow status: %s", failedStatus(resp, respBody, secretValues(headers)))
	}

	var result map[string]interface{}
	if err := json.Unmarshal(respBody, &result); err != nil {
		return "", fmt.Errorf("airflow status: parsing response: %w", err)
	}

	state, _ := result["state"].(string)
	if state == "" {
		return "", fmt.Errorf("airflow status: response missing state field")
	}

	return state, nil
}
