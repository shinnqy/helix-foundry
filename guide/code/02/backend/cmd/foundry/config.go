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
)

type Config struct {
	Local LocalConfig `koanf:"local"`
	Log   LogConfig   `koanf:"log"`
}

type LocalConfig struct {
	Listen ListenConfig `koanf:"listen"`
}

type ListenConfig struct {
	Health string `koanf:"health"`
}

type LogConfig struct {
	Format string `koanf:"format"`
	Level  string `koanf:"level"`
}

func defaults() Config {
	return Config{
		Local: LocalConfig{Listen: ListenConfig{Health: "127.0.0.1:8083"}},
		Log:   LogConfig{Format: "json", Level: "info"},
	}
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
	if strings.TrimSpace(cfg.Local.Listen.Health) == "" {
		return nil, errors.New("local.listen.health is required")
	}
	return &cfg, nil
}
