package scheme

import "context"

// SchemeProvider resolves database attributes in the configured cluster.
type SchemeProvider interface {
	Init(ctx context.Context, config string) error
	Finish(ctx context.Context) error
	GetDatabaseContainerID(ctx context.Context, databaseName string) (string, error)
}
