package typeconv

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

type RowConverter struct {
	row        map[string]interface{}
	dateLayout string
}

func NewRowConverter(row map[string]interface{}) *RowConverter {
	return &RowConverter{
		row:        row,
		dateLayout: "4/4/2006 15:04",
	}
}

func (c *RowConverter) WithDateLayout(layout string) *RowConverter {
	c.dateLayout = layout
	return c
}

func (c *RowConverter) GetString(key string) (string, error) {
	val, ok := c.row[key]
	if !ok {
		return "", fmt.Errorf("key %s not found", key)
	}
	return ToString(val)
}

func (c *RowConverter) GetStringOrDefault(key string, defaultVal string) string {
	val, err := c.GetString(key)
	if err != nil || val == "" {
		return defaultVal
	}
	return val
}

func (c *RowConverter) GetInt(key string) (int, error) {
	val, ok := c.row[key]
	if !ok {
		return 0, fmt.Errorf("key %s not found", key)
	}
	return ToInt(val)
}

func (c *RowConverter) GetIntOrDefault(key string, defaultVal int) int {
	val, err := c.GetInt(key)
	if err != nil {
		return defaultVal
	}
	return val
}

func (c *RowConverter) GetFloat(key string) (float64, error) {
	val, ok := c.row[key]
	if !ok {
		return 0, fmt.Errorf("key %s not found", key)
	}
	return ToFloat64(val)
}

func (c *RowConverter) GetFloatOrDefault(key string, defaultVal float64) float64 {
	val, err := c.GetFloat(key)
	if err != nil {
		return defaultVal
	}
	return val
}

func (c *RowConverter) GetTime(key string) (time.Time, error) {
	val, ok := c.row[key]
	if !ok {
		return time.Time{}, fmt.Errorf("key %s not found", key)
	}
	return ToTime(val, c.dateLayout)
}

func (c *RowConverter) GetTimeOrDefault(key string, defaultVal time.Time) time.Time {
	val, err := c.GetTime(key)
	if err != nil {
		return defaultVal
	}
	return val
}

func (c *RowConverter) GetBool(key string) (bool, error) {
	val, ok := c.row[key]
	if !ok {
		return false, fmt.Errorf("key %s not found", key)
	}
	return ToBool(val)
}

func (c *RowConverter) GetBoolOrDefault(key string, defaultVal bool) bool {
	val, err := c.GetBool(key)
	if err != nil {
		return defaultVal
	}
	return val
}

func (c *RowConverter) Has(key string) bool {
	_, ok := c.row[key]
	return ok
}

func ToString(val interface{}) (string, error) {
	switch v := val.(type) {
	case string:
		return strings.TrimSpace(v), nil
	case nil:
		return "", nil
	case []byte:
		return string(v), nil
	default:
		return fmt.Sprintf("%v", v), nil
	}
}

func ToInt(val interface{}) (int, error) {
	switch v := val.(type) {
	case int:
		return v, nil
	case int8:
		return int(v), nil
	case int16:
		return int(v), nil
	case int32:
		return int(v), nil
	case int64:
		return int(v), nil
	case uint:
		return int(v), nil
	case uint8:
		return int(v), nil
	case uint16:
		return int(v), nil
	case uint32:
		return int(v), nil
	case uint64:
		return int(v), nil
	case float32:
		return int(v), nil
	case float64:
		return int(v), nil
	case string:
		return strconv.Atoi(strings.TrimSpace(v))
	case nil:
		return 0, nil
	default:
		return 0, fmt.Errorf("cannot convert %T to int", val)
	}
}

func ToFloat64(val interface{}) (float64, error) {
	switch v := val.(type) {
	case float64:
		return v, nil
	case float32:
		return float64(v), nil
	case int:
		return float64(v), nil
	case int8:
		return float64(v), nil
	case int16:
		return float64(v), nil
	case int32:
		return float64(v), nil
	case int64:
		return float64(v), nil
	case uint:
		return float64(v), nil
	case uint8:
		return float64(v), nil
	case uint16:
		return float64(v), nil
	case uint32:
		return float64(v), nil
	case uint64:
		return float64(v), nil
	case string:
		return strconv.ParseFloat(strings.TrimSpace(v), 64)
	case nil:
		return 0, nil
	default:
		return 0, fmt.Errorf("cannot convert %T to float64", val)
	}
}

var defaultDateLayouts = []string{
	"2006-01-02T15:04:05Z07:00",
	"2006-01-02T15:04:05Z",
	"2006-01-02T15:04:05",
	"2006-01-02 15:04:05",
	"2006-01-02",
	"1/2/2006 15:04",
	"1/2/2006",
	"01/02/2006 15:04:05",
	"01/02/2006",
	"4/4/2006 15:04",
}

func ToTime(val interface{}, primaryLayout string) (time.Time, error) {
	switch v := val.(type) {
	case time.Time:
		return v, nil
	case string:
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			return time.Time{}, nil
		}

		if primaryLayout != "" {
			if t, err := time.Parse(primaryLayout, trimmed); err == nil {
				return t, nil
			}
		}

		for _, layout := range defaultDateLayouts {
			if t, err := time.Parse(layout, trimmed); err == nil {
				return t, nil
			}
		}

		return time.Time{}, fmt.Errorf("cannot parse date string: %s", trimmed)
	case int64:
		return time.Unix(v, 0), nil
	case float64:
		return time.Unix(int64(v), 0), nil
	case nil:
		return time.Time{}, nil
	default:
		return time.Time{}, fmt.Errorf("cannot convert %T to time.Time", val)
	}
}

func ToBool(val interface{}) (bool, error) {
	switch v := val.(type) {
	case bool:
		return v, nil
	case int:
		return v != 0, nil
	case int64:
		return v != 0, nil
	case float64:
		return v != 0, nil
	case string:
		trimmed := strings.TrimSpace(strings.ToLower(v))
		switch trimmed {
		case "true", "1", "yes", "y", "on":
			return true, nil
		case "false", "0", "no", "n", "off", "":
			return false, nil
		default:
			return false, fmt.Errorf("cannot parse bool from string: %s", v)
		}
	case nil:
		return false, nil
	default:
		return false, fmt.Errorf("cannot convert %T to bool", val)
	}
}
