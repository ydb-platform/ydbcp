package scheme

import (
	"context"

	"ydbcp/internal/config"
	"ydbcp/internal/plugin"
	"ydbcp/pkg/plugins/scheme"
)

func NewSchemeProvider(ctx context.Context, cfg config.PluginConfig) (scheme.SchemeProvider, error) {
	return plugin.Load[scheme.SchemeProvider](ctx, cfg, "SchemeProvider", "scheme")
}
