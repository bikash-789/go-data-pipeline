package constants

import "time"

const (
	RawOrdersTable    = "raw_orders"
	RawCustomersTable = "raw_customers"

	DefaultConfigPath = "./config/values-dev.yaml"

	DefaultBatchSize        = 1000
	DefaultAPITimeout       = 30 * time.Second
	DefaultScraperTimeout   = 60 * time.Second
	DefaultPipelineTimeout  = 30 * time.Minute
	DefaultHeartbeatTimeout = 5 * time.Minute

	DefaultDateLayout = "4/4/2006 15:04"
	DefaultCountry    = "Unknown"

	EmailPattern = `^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$`
)
