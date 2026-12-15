module github.com/thalesfsp/dal/mysql/v4

go 1.26.11

require (
	github.com/doug-martin/goqu/v9 v9.25.0
	github.com/eapache/go-resiliency v1.7.0
	github.com/go-sql-driver/mysql v1.10.1
	github.com/jmoiron/sqlx v1.4.0
	github.com/mattn/go-sqlite3 v1.14.53
	github.com/stretchr/testify v1.12.1
	github.com/thalesfsp/customerror/v2 v2.3.0
	github.com/thalesfsp/dal/sqlcommon/v4 v4.0.0
	github.com/thalesfsp/dal/v4 v4.0.0
	github.com/thalesfsp/params/v2 v2.0.1
	github.com/thalesfsp/status v1.0.22
	github.com/thalesfsp/validation v0.1.0
)

require (
	filippo.io/edwards25519 v1.2.0 // indirect
	github.com/acarl005/stripansi v0.0.0-20180116102854-5a71ef0e047d // indirect
	github.com/araddon/dateparse v0.0.0-20210429162001-6b43995a97de // indirect
	github.com/emirpasic/gods v1.18.1 // indirect
	github.com/fatih/color v1.19.0 // indirect
	github.com/gabriel-vasile/mimetype v1.4.16 // indirect
	github.com/go-playground/locales v0.14.2 // indirect
	github.com/go-playground/universal-translator v0.18.2 // indirect
	github.com/go-playground/validator/v10 v10.30.6 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/leodido/go-urn v1.5.0 // indirect
	github.com/mattn/go-colorable v0.1.16 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/pelletier/go-toml v1.9.5 // indirect
	github.com/thalesfsp/concurrentloop v1.6.0 // indirect
	github.com/thalesfsp/configurer v1.3.35 // indirect
	github.com/thalesfsp/customerror v1.2.9 // indirect
	github.com/thalesfsp/randomness v0.1.0 // indirect
	github.com/thalesfsp/sypl/v2 v2.1.0 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/crypto v0.59.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	gopkg.in/yaml.v2 v2.4.0 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)

replace (
	github.com/thalesfsp/dal/sqlcommon/v4 => ../sqlcommon
	github.com/thalesfsp/dal/v4 => ../
)
