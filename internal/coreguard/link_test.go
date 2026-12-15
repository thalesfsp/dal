package coreguard

// Every core package, linked into this test binary so TestNothingStartsAtInit
// sees whatever their imports start at init.
import (
	_ "github.com/thalesfsp/dal/v4/file"
	_ "github.com/thalesfsp/dal/v4/memory"
	_ "github.com/thalesfsp/dal/v4/storage"
)
