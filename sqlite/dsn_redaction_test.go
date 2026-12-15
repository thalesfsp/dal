package sqlite

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConfig_JSONRedactsDataSourceName(t *testing.T) {
	cfg := &Config{
		DataSourceName: "postgres://user:" + "super_secret_pw@db.example.com/prod",
		DriverName:     "sqlite3",
	}

	raw, err := json.Marshal(cfg)
	require.NoError(t, err)

	// Negative: sensitive DSN must never serialize to JSON.
	assert.NotContains(t, string(raw), "super_secret_pw")
	assert.NotContains(t, string(raw), "dataSourceName")

	// Positive: non-sensitive driverName still serializes.
	assert.Contains(t, string(raw), `"driverName":"sqlite3"`)
}
