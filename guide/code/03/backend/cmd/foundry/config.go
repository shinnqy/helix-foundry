package main

import (
	"errors"
	"fmt"
	"strings"

	"github.com/go-viper/mapstructure/v2"
	"github.com/knadh/koanf/parsers/yaml"
	"github.com/knadh/koanf/providers/env"
	"github.com/knadh/koanf/providers/file"
	"github.com/knadh/koanf/providers/structs"
	"github.com/knadh/koanf/v2"

	foundryconfig "github.com/helixdb/helix-foundry/backend/config"
	"github.com/helixdb/helix-foundry/backend/local"
)

type Config struct {
	Foundry foundryconfig.Foundry `koanf:"foundry"`
	Billing BillingConfig         `koanf:"billing"`
	DB      DBConfig              `koanf:"db"`
	Local   LocalConfig           `koanf:"local"`
	Log     LogConfig             `koanf:"log"`
}

// BillingConfig holds billing.autumn.foundry: the plan catalog. An install
// sells none, so its one plan is every workspace's.
type BillingConfig struct {
	Autumn struct {
		Foundry foundryconfig.Billing `koanf:"foundry"`
	} `koanf:"autumn"`
}

// DBConfig is the install's MySQL database, which it migrates at every start.
type DBConfig struct {
	DSN string `koanf:"dsn"`
}

type LocalConfig struct {
	SiteToken  string       `koanf:"site_token"`
	Listen     ListenConfig `koanf:"listen"`
	SecretsDir string       `koanf:"secrets_dir"`
}

// call REST, and gRPC and health stay on loopback.
type ListenConfig struct {
	REST   string `koanf:"rest"`
	GRPC   string `koanf:"grpc"`
	Health string `koanf:"health"`
}

type LogConfig struct {
	Format string `koanf:"format"`
	Level  string `koanf:"level"`
}

func defaults() Config {
	cfg := Config{
		Local: LocalConfig{Listen: ListenConfig{REST: "127.0.0.1:8081", GRPC: "127.0.0.1:50061", Health: "127.0.0.1:8083"}},
		Log:   LogConfig{Format: "json", Level: "info"},
	}
	cfg.Billing.Autumn.Foundry.Plans = foundryconfig.DefaultPlans()
	return cfg
}

func (c *Config) foundry() *foundryconfig.Config {
	return &foundryconfig.Config{Foundry: c.Foundry, Billing: c.Billing.Autumn.Foundry}
}

func load(path string) (*Config, error) {
	k := koanf.New(".")
	if err := k.Load(structs.Provider(defaults(), "koanf"), nil); err != nil {
		return nil, fmt.Errorf("load defaults: %w", err)
	}
	if path != "" {
		if err := k.Load(file.Provider(path), yaml.Parser()); err != nil {
			return nil, fmt.Errorf("load %s: %w", path, err)
		}
	}
	single := env.Provider("HELIX_", ".", func(s string) string {
		return strings.ReplaceAll(strings.ToLower(strings.TrimPrefix(s, "HELIX_")), "_", ".")
	})
	nested := env.Provider("HELIX_", ".", func(s string) string {
		s = strings.TrimPrefix(s, "HELIX_")
		if !strings.Contains(s, "__") {
			return ""
		}
		return strings.ToLower(strings.ReplaceAll(s, "__", "."))
	})
	for _, p := range []*env.Env{single, nested} {
		if err := k.Load(p, nil); err != nil {
			return nil, fmt.Errorf("load env: %w", err)
		}
	}
	var cfg Config
	if err := k.UnmarshalWithConf("", &cfg, koanf.UnmarshalConf{
		Tag: "koanf",
		DecoderConfig: &mapstructure.DecoderConfig{
			Result:           &cfg,
			TagName:          "koanf",
			WeaklyTypedInput: true,
			DecodeHook: mapstructure.ComposeDecodeHookFunc(
				mapstructure.StringToTimeDurationHookFunc(),
				mapstructure.StringToSliceHookFunc(","),
			),
		},
	}); err != nil {
		return nil, fmt.Errorf("unmarshal config: %w", err)
	}
	if err := cfg.fillSecrets(); err != nil {
		return nil, err
	}
	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("validate config: %w", err)
	}
	return &cfg, nil
}

func (c *Config) validate() error {
	if strings.TrimSpace(c.DB.DSN) == "" {
		return errors.New("db.dsn is required")
	}
	if len(c.Local.SiteToken) < local.MinSiteToken {
		return fmt.Errorf("local.site_token must be at least %d bytes", local.MinSiteToken)
	}
	for _, listen := range []string{c.Local.Listen.REST, c.Local.Listen.GRPC, c.Local.Listen.Health} {
		if strings.TrimSpace(listen) == "" {
			return errors.New("the REST, gRPC and health listeners are required")
		}
	}
	return nil
}
