package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"

	"modern-data-quality-pipeline/internal/constants"
	"modern-data-quality-pipeline/pkg/logger"
)

type HTTPMethod string

const (
	HTTPMethodGet  HTTPMethod = "GET"
	HTTPMethodPost HTTPMethod = "POST"
)

type AuthType string

const (
	AuthTypeNone   AuthType = ""
	AuthTypeBearer AuthType = "bearer"
	AuthTypeBasic  AuthType = "basic"
)

type APIConfig struct {
	BaseURL     string
	Endpoint    string
	Method      HTTPMethod
	Headers     map[string]string
	QueryParams map[string]string
	AuthType    AuthType
	AuthToken   string
}

type RawData struct {
	Headers []string
	Rows    []map[string]interface{}
}

type RESTExtractor struct {
	config APIConfig
	client *http.Client
	logger logger.Logger
}

func NewRESTExtractor(config APIConfig, log logger.Logger) *RESTExtractor {
	return &RESTExtractor{
		config: config,
		client: &http.Client{
			Timeout: constants.DefaultAPITimeout,
		},
		logger: log,
	}
}

func (e *RESTExtractor) SourceType() string {
	return "api"
}

func (e *RESTExtractor) Extract(ctx context.Context) (*RawData, error) {
	e.logger.Info("extracting data from REST API", "url", e.config.BaseURL+e.config.Endpoint)

	reqURL, err := url.Parse(e.config.BaseURL + e.config.Endpoint)
	if err != nil {
		return nil, fmt.Errorf("failed to parse URL: %w", err)
	}

	query := reqURL.Query()
	for k, v := range e.config.QueryParams {
		query.Set(k, v)
	}
	reqURL.RawQuery = query.Encode()

	method := string(e.config.Method)
	if method == "" {
		method = http.MethodGet
	}

	req, err := http.NewRequestWithContext(ctx, method, reqURL.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	for k, v := range e.config.Headers {
		req.Header.Set(k, v)
	}

	if e.config.AuthType == AuthTypeBearer && e.config.AuthToken != "" {
		req.Header.Set("Authorization", "Bearer "+e.config.AuthToken)
	}

	resp, err := e.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to execute request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("API returned non-success status %d: %s", resp.StatusCode, string(body))
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response body: %w", err)
	}

	var data []map[string]interface{}
	if err := json.Unmarshal(body, &data); err != nil {
		var singleObj map[string]interface{}
		if err := json.Unmarshal(body, &singleObj); err != nil {
			return nil, fmt.Errorf("failed to unmarshal response: %w", err)
		}

		if items, ok := singleObj["data"].([]interface{}); ok {
			for _, item := range items {
				if m, ok := item.(map[string]interface{}); ok {
					data = append(data, m)
				}
			}
		} else if items, ok := singleObj["results"].([]interface{}); ok {
			for _, item := range items {
				if m, ok := item.(map[string]interface{}); ok {
					data = append(data, m)
				}
			}
		} else {
			data = append(data, singleObj)
		}
	}

	if len(data) == 0 {
		return &RawData{
			Headers: []string{},
			Rows:    []map[string]interface{}{},
		}, nil
	}

	headers := make([]string, 0)
	headerSet := make(map[string]bool)
	for _, row := range data {
		for key := range row {
			if !headerSet[key] {
				headers = append(headers, key)
				headerSet[key] = true
			}
		}
	}

	e.logger.Info("REST API extraction completed", "rows", len(data))

	return &RawData{
		Headers: headers,
		Rows:    data,
	}, nil
}
