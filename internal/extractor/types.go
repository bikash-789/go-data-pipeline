package extractor

type SourceType string

const (
	SourceTypeCSV       SourceType = "csv"
	SourceTypeJSON      SourceType = "json"
	SourceTypeMySQL     SourceType = "mysql"
	SourceTypePostgres  SourceType = "postgres"
	SourceTypeAPI       SourceType = "api"
	SourceTypeWebScrape SourceType = "webscrape"
)

func (s SourceType) String() string {
	return string(s)
}

func (s SourceType) IsValid() bool {
	switch s {
	case SourceTypeCSV, SourceTypeJSON, SourceTypeMySQL,
		SourceTypePostgres, SourceTypeAPI, SourceTypeWebScrape:
		return true
	}
	return false
}

func AllSourceTypes() []SourceType {
	return []SourceType{
		SourceTypeCSV, SourceTypeJSON, SourceTypeMySQL,
		SourceTypePostgres, SourceTypeAPI, SourceTypeWebScrape,
	}
}

type DatabaseConfig struct {
	Host     string
	Port     int
	User     string
	Password string
	Database string
	Query    string
}

type HTTPMethod string

const (
	HTTPMethodGet  HTTPMethod = "GET"
	HTTPMethodPost HTTPMethod = "POST"
	HTTPMethodPut  HTTPMethod = "PUT"
)

func (m HTTPMethod) String() string {
	return string(m)
}

type AuthType string

const (
	AuthTypeNone   AuthType = ""
	AuthTypeBearer AuthType = "bearer"
	AuthTypeBasic  AuthType = "basic"
)

func (a AuthType) String() string {
	return string(a)
}

type APIConfig struct {
	BaseURL     string
	Endpoint    string
	Method      HTTPMethod
	Headers     map[string]string
	QueryParams map[string]string
	AuthType    AuthType
	AuthToken   string
}

type WebScraperConfig struct {
	URL       string
	Selectors map[string]string
	Timeout   int
}

type ExtractorConfig struct {
	SourceType SourceType
	FilePath   string
	DBConfig   *DatabaseConfig
	APIConfig  *APIConfig
	WebConfig  *WebScraperConfig
}
