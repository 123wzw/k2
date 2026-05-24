package service

import (
	"os"

	"gopkg.in/yaml.v2"
)

type LocalMQTTConfig struct {
	Broker   string `yaml:"broker"`
	ClientID string `yaml:"client_id"`
	Username string `yaml:"username"`
	Password string `yaml:"password"`
	Topic    string `yaml:"topic"`
	QoS      byte   `yaml:"qos"`
}

type RemoteMQTTConfig struct {
	Broker   string `yaml:"broker"`
	ClientID string `yaml:"client_id"`
	Username string `yaml:"username"`
	Password string `yaml:"password"`
	QoS      byte   `yaml:"qos"`
}

type PostgreSQLConfig struct {
	Host     string `yaml:"host"`
	Port     int    `yaml:"port"`
	User     string `yaml:"user"`
	Password string `yaml:"password"`
	DBName   string `yaml:"dbname"`
	SSLMode  string `yaml:"sslmode"`
}

type Config struct {
	LocalMQTT        LocalMQTTConfig    `yaml:"local_mqtt"`
	RemoteMQTT       RemoteMQTTConfig   `yaml:"remote_mqtt"`
	PostgreSQL       PostgreSQLConfig   `yaml:"postgresql"`
	Redis            RedisConfig        `yaml:"redis"`
	HTTP             HTTPConfig         `yaml:"http"`
	RuleScriptPath   string             `yaml:"rule_script_path"`
	RuleScriptReload bool               `yaml:"rule_script_reload"`
	RuleScript       string             `yaml:"-"`
}

func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var cfg Config
	err = yaml.Unmarshal(data, &cfg)
	if err != nil {
		return nil, err
	}

	if cfg.RuleScriptPath != "" {
		script, err := LoadLuaScript(cfg.RuleScriptPath)
		if err != nil {
			return nil, err
		}
		cfg.RuleScript = script
	}

	return &cfg, nil
}

func LoadLuaScript(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return string(data), nil
}
