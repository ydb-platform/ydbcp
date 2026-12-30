package config

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"ydbcp/internal/util/log_keys"

	"ydbcp/internal/util/xlog"

	"github.com/creasty/defaults"
	"go.uber.org/zap"
	"gopkg.in/yaml.v3"
)

type S3Config struct {
	Endpoint            string `yaml:"endpoint"`
	Region              string `yaml:"region"`
	Bucket              string `yaml:"bucket"`
	PathPrefix          string `yaml:"path_prefix"`
	AccessKeyIDPath     string `yaml:"access_key_id_path"`
	SecretAccessKeyPath string `yaml:"secret_access_key_path"`
	S3ForcePathStyle    bool   `yaml:"s3_force_path_style" default:"false"`
	IsMock              bool
}

// K8sJWTAuthConfig configures authentication using a Kubernetes projected volume JWT.
// This is an alternative to OAuth2KeyFile for environments where K8s service account
// tokens are available and automatically rotated.
type K8sJWTAuthConfig struct {
	K8sTokenPath         string `yaml:"k8s_token_path"`
	TokenServiceEndpoint string `yaml:"token_service_endpoint"`
	SubjectToken         string `yaml:"subject_token"`
	SubjectTokenType     string `yaml:"subject_token_type"`
}

type YDBConnectionConfig struct {
	ConnectionString   string            `yaml:"connection_string"`
	Insecure           bool              `yaml:"insecure" default:"false"`
	Discovery          bool              `yaml:"discovery" default:"true"`
	DialTimeoutSeconds uint32            `yaml:"dial_timeout_seconds" default:"5"`
	OAuth2KeyFile      string            `yaml:"oauth2_key_file"`
	K8sJWTAuth         *K8sJWTAuthConfig `yaml:"k8s_jwt_auth,omitempty"`
	EnableSDKMetrics   bool              `yaml:"enable_sdk_metrics" default:"true"`
}

type ClientConnectionConfig struct {
	Insecure               bool              `yaml:"insecure" default:"false"`
	Discovery              bool              `yaml:"discovery" default:"true"`
	DialTimeoutSeconds     uint32            `yaml:"dial_timeout_seconds" default:"5"`
	OAuth2KeyFile          string            `yaml:"oauth2_key_file"`
	K8sJWTAuth             *K8sJWTAuthConfig `yaml:"k8s_jwt_auth,omitempty"`
	AllowedEndpointDomains []string          `yaml:"allowed_endpoint_domains"`
	AllowInsecureEndpoint  bool              `yaml:"allow_insecure_endpoint" default:"false"`
}

func (c *K8sJWTAuthConfig) Validate() error {
	if c.K8sTokenPath == "" {
		return errors.New("k8s_token_path is required")
	}
	if c.TokenServiceEndpoint == "" {
		return errors.New("token_service_endpoint is required")
	}
	if c.SubjectToken == "" {
		return errors.New("subject_token is required")
	}
	if c.SubjectTokenType == "" {
		return errors.New("subject_token_type is required")
	}
	return nil
}

func (c *YDBConnectionConfig) Validate() error {
	if c.OAuth2KeyFile != "" && c.K8sJWTAuth != nil {
		return errors.New("oauth2_key_file and k8s_jwt_auth are mutually exclusive")
	}
	if c.K8sJWTAuth != nil {
		if err := c.K8sJWTAuth.Validate(); err != nil {
			return fmt.Errorf("k8s_jwt_auth: %w", err)
		}
	}
	return nil
}

func (c *ClientConnectionConfig) Validate() error {
	if c.OAuth2KeyFile != "" && c.K8sJWTAuth != nil {
		return errors.New("oauth2_key_file and k8s_jwt_auth are mutually exclusive")
	}
	if c.K8sJWTAuth != nil {
		if err := c.K8sJWTAuth.Validate(); err != nil {
			return fmt.Errorf("k8s_jwt_auth: %w", err)
		}
	}
	return nil
}

type PluginConfig struct {
	PluginPath    string      `yaml:"plugin_path"`
	Configuration interface{} `yaml:"configuration"`
}

type GRPCServerConfig struct {
	BindAddress        string `yaml:"bind_address"`
	BindPort           uint16 `yaml:"bind_port" default:"2135"`
	TLSCertificatePath string `yaml:"tls_certificate_path"`
	TLSKeyPath         string `yaml:"tls_key_path"`
	ProtoPackageAlias  string `yaml:"proto_package_alias"`
}

type MetricsServerConfig struct {
	BindAddress        string `yaml:"bind_address"`
	BindPort           uint16 `yaml:"bind_port" default:"8080"`
	TLSCertificatePath string `yaml:"tls_certificate_path"`
	TLSKeyPath         string `yaml:"tls_key_path"`
}

// BackupsCompressionLevelMin/Max define the valid range for backups_compression_level (zstd level).
const (
	BackupsCompressionLevelMin = 1
	BackupsCompressionLevelMax = 22
)

type FeatureFlagsConfig struct {
	DisableTTLDeletion       bool `yaml:"disable_ttl_deletion" default:"false"`
	EnableNewPathsFormat     bool `yaml:"enable_new_paths_format" default:"false"`
	EnableBackupsEncryption  bool `yaml:"enable_backups_encryption" default:"false"`
	EnableBackupsCompression bool `yaml:"enable_backups_compression" default:"false"`
	EnableCrossRegionRestore bool `yaml:"enable_cross_region_backup_restore" default:"false"`
	BackupsCompresionLevel   int  `yaml:"backups_compression_level" default:"1"`
}

func (c *FeatureFlagsConfig) Validate() error {
	if c.BackupsCompresionLevel < BackupsCompressionLevelMin || c.BackupsCompresionLevel > BackupsCompressionLevelMax {
		return fmt.Errorf("backups_compression_level must be between %d and %d, got %d",
			BackupsCompressionLevelMin, BackupsCompressionLevelMax, c.BackupsCompresionLevel)
	}
	return nil
}

type LogConfig struct {
	DuplicateToFile string `yaml:"duplicate_to_file"`
	Level           string `yaml:"level" default:"DEBUG"`
}

type OperationProcessorConfig struct {
	OperationTtlSeconds      int64 `yaml:"operation_ttl_seconds" default:"86400"`
	ProcessorIntervalSeconds int64 `yaml:"processor_interval_seconds" default:"10"`
	MinRetryBackoffSeconds   int64 `yaml:"min_retry_backoff_seconds" default:"60"`
}

type AuditConfig struct {
	EventsDestination string `yaml:"events_destination"`
}

type QuotaConfig struct {
	SchedulesPerDB int `yaml:"schedules_per_db" default:"10"`
}

type Validatable interface {
	Validate() error
}

type Config struct {
	DBConnection       YDBConnectionConfig      `yaml:"db_connection"`
	ClientConnection   ClientConnectionConfig   `yaml:"client_connection"`
	S3                 S3Config                 `yaml:"s3"`
	Auth               PluginConfig             `yaml:"auth"`
	KMS                PluginConfig             `yaml:"kms"`
	Scheme             PluginConfig             `yaml:"scheme"`
	GRPCServer         GRPCServerConfig         `yaml:"grpc_server"`
	MetricsServer      MetricsServerConfig      `yaml:"metrics_server"`
	OperationProcessor OperationProcessorConfig `yaml:"operation_processor"`
	Audit              AuditConfig              `yaml:"audit"`
	Log                LogConfig                `yaml:"log"`
	Quota              QuotaConfig              `yaml:"quota"`
	FeatureFlags       FeatureFlagsConfig       `yaml:"feature_flags"`
}

type ClusterConnectionConfig struct {
	Endpoint      string            `yaml:"endpoint"`
	OAuth2KeyFile string            `yaml:"oauth2_key_file"`
	K8sJWTAuth    *K8sJWTAuthConfig `yaml:"k8s_jwt_auth,omitempty"`
}

func (c *ClusterConnectionConfig) Validate() error {
	if c.OAuth2KeyFile != "" && c.K8sJWTAuth != nil {
		return errors.New("oauth2_key_file and k8s_jwt_auth are mutually exclusive")
	}
	if c.K8sJWTAuth != nil {
		if err := c.K8sJWTAuth.Validate(); err != nil {
			return fmt.Errorf("k8s_jwt_auth: %w", err)
		}
	}
	return nil
}

type ControlPlaneConnectionConfig struct {
	Endpoint      string            `yaml:"endpoint"`
	OAuth2KeyFile string            `yaml:"oauth2_key_file"`
	K8sJWTAuth    *K8sJWTAuthConfig `yaml:"k8s_jwt_auth,omitempty"`
}

func (c *ControlPlaneConnectionConfig) Validate() error {
	if c.OAuth2KeyFile != "" && c.K8sJWTAuth != nil {
		return errors.New("oauth2_key_file and k8s_jwt_auth are mutually exclusive")
	}
	if c.K8sJWTAuth != nil {
		if err := c.K8sJWTAuth.Validate(); err != nil {
			return fmt.Errorf("k8s_jwt_auth: %w", err)
		}
	}
	return nil
}

type WatcherConfig struct {
	ClusterConnection      ClusterConnectionConfig      `yaml:"ydb"`
	ControlPlaneConnection ControlPlaneConnectionConfig `yaml:"ydbcp"`
	DBExceptions           []string                     `yaml:"db_exceptions"`
	MetricsServer          MetricsServerConfig          `yaml:"metrics_server"`
}

var (
	validDomainFilter = regexp.MustCompile(`^[A-Za-z\.][A-Za-z0-9\-\.]+[A-Za-z]$`)
)

func (c Config) ToString() (string, error) {
	data, err := yaml.Marshal(&c)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func (c WatcherConfig) ToString() (string, error) {
	data, err := yaml.Marshal(&c)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func InitConfig[Conf Validatable](ctx context.Context, confPath string) (*Conf, error) {
	if len(confPath) == 0 {
		return nil, errors.New("configuration file path is empty")
	}
	ctx = xlog.With(ctx, zap.String(log_keys.ConfigPath, confPath))
	confTxt, err := os.ReadFile(confPath)
	if err != nil {
		xlog.Error(ctx, "Unable to read configuration file", zap.Error(err))
		return nil, err
	}
	confTxt = []byte(os.ExpandEnv(string(confTxt)))
	var config Conf
	if err = defaults.Set(&config); err != nil {
		xlog.Error(ctx, "Unable to set default configuration parameters", zap.Error(err))
		return nil, err
	}

	err = yaml.Unmarshal(confTxt, &config)
	if err != nil {
		xlog.Error(ctx, "Unable to parse configuration file", zap.Error(err))
		return nil, err
	}
	if val := config.Validate(); val != nil {
		err = json.Unmarshal(confTxt, &config)
		if err != nil {
			xlog.Error(ctx, "Unable to parse configuration file", zap.Error(err))
			return nil, err
		}
		if config.Validate() != nil {
			return nil, val
		} else {
			return &config, nil
		}
	}
	return &config, nil
}

func (c Config) Validate() error {
	emp := YDBConnectionConfig{}
	if c.DBConnection == emp {
		return errors.New("empty config")
	}
	if err := c.DBConnection.Validate(); err != nil {
		return fmt.Errorf("db_connection: %w", err)
	}
	if err := c.ClientConnection.Validate(); err != nil {
		return fmt.Errorf("client_connection: %w", err)
	}
	if err := c.FeatureFlags.Validate(); err != nil {
		return fmt.Errorf("feature_flags: %w", err)
	}
	for _, domain := range c.ClientConnection.AllowedEndpointDomains {
		if !validDomainFilter.MatchString(domain) {
			return fmt.Errorf("incorrect domain filter in allowed_endpoint_domains: %s", domain)
		}
	}
	return nil
}

func (c WatcherConfig) Validate() error {
	if c.ClusterConnection.Endpoint == "" {
		return errors.New("empty config")
	}
	if err := c.ClusterConnection.Validate(); err != nil {
		return fmt.Errorf("ydb: %w", err)
	}
	if err := c.ControlPlaneConnection.Validate(); err != nil {
		return fmt.Errorf("ydbcp: %w", err)
	}
	return nil
}

func readSecret(filename string) (string, error) {
	rawSecret, err := os.ReadFile(filename)
	if err != nil {
		return "", fmt.Errorf("can't read file %s: %w", filename, err)
	}
	return strings.TrimSpace(string(rawSecret)), nil
}

func (c *S3Config) AccessKey() (string, error) {
	if c.IsMock {
		return "", nil
	}
	return readSecret(c.AccessKeyIDPath)
}

func (c *S3Config) SecretKey() (string, error) {
	if c.IsMock {
		return "", nil
	}
	return readSecret(c.SecretAccessKeyPath)

}

func (c *PluginConfig) ConfigurationString() (string, error) {
	txt, err := yaml.Marshal(c.Configuration)
	if err != nil {
		return "", fmt.Errorf("can't marshal Auth.Configuration to YAML: %w", err)
	}
	return string(txt), nil
}
