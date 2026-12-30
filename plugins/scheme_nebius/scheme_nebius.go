package main

import (
	"context"
	"fmt"

	"github.com/ydb-platform/ydb-go-sdk/v3/credentials"
	"google.golang.org/grpc"
	"gopkg.in/yaml.v3"

	"ydbcp/internal/config"
	localauth "ydbcp/internal/credentials"
	"ydbcp/internal/util/tls_setup"
	"ydbcp/pkg/plugins/scheme"
)

type pluginConfig struct {
	StorageEndpoint string                  `yaml:"storage_endpoint"`
	K8sJWTAuth      config.K8sJWTAuthConfig `yaml:"k8s_jwt_auth"`
}

type schemeProviderNebius struct {
	conn  *grpc.ClientConn
	creds credentials.Credentials
}

func (p *schemeProviderNebius) Init(_ context.Context, rawConfig string) error {
	var cfg pluginConfig
	if err := yaml.Unmarshal([]byte(rawConfig), &cfg); err != nil {
		return fmt.Errorf("scheme: parse config: %w", err)
	}
	endpoint, tls := tls_setup.ParseEndpoint(cfg.StorageEndpoint)
	if !tls || endpoint == "" {
		return fmt.Errorf("scheme: expected storage_endpoint in grpcs://host:port format")
	}
	creds, err := localauth.NewK8sJWTCredentials(localauth.K8sJWTConfig(cfg.K8sJWTAuth))
	if err != nil {
		return fmt.Errorf("scheme: initialize storage credentials: %w", err)
	}
	tlsOption, err := tls_setup.LoadTLSCredentials(nil, false)
	if err != nil {
		return fmt.Errorf("scheme: load storage TLS credentials: %w", err)
	}
	conn, err := grpc.NewClient(endpoint, tlsOption)
	if err != nil {
		return fmt.Errorf("scheme: create storage client: %w", err)
	}
	p.conn, p.creds = conn, creds
	return nil
}

func (p *schemeProviderNebius) Finish(_ context.Context) error {
	if p.conn == nil {
		return nil
	}
	return p.conn.Close()
}

var SchemeProvider schemeProviderNebius
var _ scheme.SchemeProvider = &SchemeProvider

func main() {}
