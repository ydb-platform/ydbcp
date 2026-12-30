package scheme

import (
	"context"

	"ydbcp/internal/util/xlog"
	"ydbcp/pkg/plugins/scheme"
)

type schemeProviderDummy struct{}

func (p *schemeProviderDummy) Init(ctx context.Context, _ string) error {
	xlog.Info(ctx, "SchemeProviderDummy was initialized successfully")
	return nil
}

func (p *schemeProviderDummy) Finish(ctx context.Context) error {
	xlog.Info(ctx, "SchemeProviderDummy finished")
	return nil
}

func (p *schemeProviderDummy) GetDatabaseContainerID(context.Context, string) (string, error) {
	return "", nil
}

func NewDummySchemeProvider(ctx context.Context) (scheme.SchemeProvider, error) {
	p := &schemeProviderDummy{}
	if err := p.Init(ctx, ""); err != nil {
		return nil, err
	}
	return p, nil
}
