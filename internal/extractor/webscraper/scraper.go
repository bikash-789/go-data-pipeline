package webscraper

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/PuerkitoBio/goquery"

	"modern-data-quality-pipeline/internal/constants"
	"modern-data-quality-pipeline/pkg/logger"
)

type WebScraperConfig struct {
	URL       string
	Selectors map[string]string
	Timeout   int
}

type RawData struct {
	Headers []string
	Rows    []map[string]interface{}
}

type WebScraperExtractor struct {
	config WebScraperConfig
	client *http.Client
	logger logger.Logger
}

func NewWebScraperExtractor(config WebScraperConfig, log logger.Logger) *WebScraperExtractor {
	timeout := constants.DefaultScraperTimeout
	if config.Timeout > 0 {
		timeout = time.Duration(config.Timeout) * time.Second
	}

	return &WebScraperExtractor{
		config: config,
		client: &http.Client{
			Timeout: timeout,
		},
		logger: log,
	}
}

func (e *WebScraperExtractor) SourceType() string {
	return "webscrape"
}

func (e *WebScraperExtractor) Extract(ctx context.Context) (*RawData, error) {
	e.logger.Info("extracting data via web scraping", "url", e.config.URL)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, e.config.URL, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("User-Agent", "Mozilla/5.0 (compatible; DataQualityBot/1.0)")

	resp, err := e.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch URL: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("received non-200 status code: %d", resp.StatusCode)
	}

	doc, err := goquery.NewDocumentFromReader(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to parse HTML: %w", err)
	}

	headers := make([]string, 0, len(e.config.Selectors))
	for key := range e.config.Selectors {
		headers = append(headers, key)
	}

	rows := make([]map[string]interface{}, 0)

	if len(e.config.Selectors) > 0 {
		var firstSelector string
		for _, sel := range e.config.Selectors {
			firstSelector = sel
			break
		}

		doc.Find(firstSelector).Each(func(i int, _ *goquery.Selection) {
			row := make(map[string]interface{})
			for key, selector := range e.config.Selectors {
				elements := doc.Find(selector)
				if i < elements.Length() {
					row[key] = strings.TrimSpace(elements.Eq(i).Text())
				}
			}
			if len(row) > 0 {
				rows = append(rows, row)
			}
		})
	}

	e.logger.Info("web scraping extraction completed", "rows", len(rows))

	return &RawData{
		Headers: headers,
		Rows:    rows,
	}, nil
}
