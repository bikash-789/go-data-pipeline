package constants

type LogLevel string

const (
	LogLevelDebug LogLevel = "debug"
	LogLevelInfo  LogLevel = "info"
	LogLevelWarn  LogLevel = "warn"
	LogLevelError LogLevel = "error"
)

func (l LogLevel) String() string {
	return string(l)
}

func (l LogLevel) IsValid() bool {
	switch l {
	case LogLevelDebug, LogLevelInfo, LogLevelWarn, LogLevelError:
		return true
	}
	return false
}

type ExecutionMode string

const (
	ExecutionModeLocal    ExecutionMode = "local"
	ExecutionModeTemporal ExecutionMode = "temporal"
)

func (m ExecutionMode) String() string {
	return string(m)
}

func (m ExecutionMode) IsValid() bool {
	switch m {
	case ExecutionModeLocal, ExecutionModeTemporal:
		return true
	}
	return false
}
