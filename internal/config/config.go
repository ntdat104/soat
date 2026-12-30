// Package config loads the environment file: where services, databases,
// Redis and Kafka live, and what the runner may do to them.
package config

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/goccy/go-yaml"
)

type Duration time.Duration

func (d *Duration) UnmarshalYAML(b []byte) error {
	var s string
	if err := yaml.Unmarshal(b, &s); err != nil {
		return err
	}
	x, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("thời lượng %q không hợp lệ (ví dụ: 500ms, 10s)", s)
	}
	*d = Duration(x)
	return nil
}

func (d Duration) Or(def time.Duration) time.Duration {
	if d <= 0 {
		return def
	}
	return time.Duration(d)
}

type Service struct {
	BaseURL  string            `yaml:"base_url"`
	Health   string            `yaml:"health"`
	Headers  map[string]string `yaml:"headers"`
	Timeout  Duration          `yaml:"timeout"`
	Insecure bool              `yaml:"tls_insecure"`
}

type Postgres struct {
	DSN        string `yaml:"dsn"`
	AllowWrite bool   `yaml:"allow_write"`
	MaxConns   int32  `yaml:"max_conns"`
}

type Redis struct {
	Mode       string            `yaml:"mode"` // standalone | cluster
	Addrs      []string          `yaml:"addrs"`
	Username   string            `yaml:"username"`
	Password   string            `yaml:"password"`
	DB         int               `yaml:"db"`
	TLS        bool              `yaml:"tls"`
	AllowWrite bool              `yaml:"allow_write"`
	AddrMap    map[string]string `yaml:"addr_map"` // announced addr -> reachable addr (NAT, port-forward)
}

type SASL struct {
	Mechanism string `yaml:"mechanism"` // plain | scram-sha-256 | scram-sha-512
	Username  string `yaml:"username"`
	Password  string `yaml:"password"`
}

type Kafka struct {
	Brokers    []string `yaml:"brokers"`
	TLS        bool     `yaml:"tls"`
	SASL       *SASL    `yaml:"sasl"`
	AllowWrite bool     `yaml:"allow_write"`
	Groups     []string `yaml:"watch_groups"` // lag shown on the dashboard
}

type Run struct {
	Workers         int      `yaml:"workers"`
	Retries         int      `yaml:"retries"`
	ScenarioTimeout Duration `yaml:"scenario_timeout"`
	StepTimeout     Duration `yaml:"step_timeout"`
	MaxEvidence     int      `yaml:"max_evidence_bytes"`
	KeepRuns        int      `yaml:"keep_runs"`
}

type Paths struct {
	Scenarios string `yaml:"scenarios"`
	Flows     string `yaml:"flows"`
	Schemas   string `yaml:"schemas"`
	Reports   string `yaml:"reports"`
}

type Config struct {
	Name     string              `yaml:"name"`
	Services map[string]Service  `yaml:"services"`
	Postgres map[string]Postgres `yaml:"postgres"`
	Redis    map[string]Redis    `yaml:"redis"`
	Kafka    map[string]Kafka    `yaml:"kafka"`
	Vars     map[string]any      `yaml:"vars"`
	Run      Run                 `yaml:"run"`
	Paths    Paths               `yaml:"paths"`
	Redact   struct {
		Keys []string `yaml:"keys"`
	} `yaml:"redact"`
}

// ${NAME}, ${NAME:-default}
var reEnv = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(:-([^}]*))?\}`)

func expandEnv(s string) (string, error) {
	var missing []string
	out := reEnv.ReplaceAllStringFunc(s, func(m string) string {
		g := reEnv.FindStringSubmatch(m)
		if v := os.Getenv(g[1]); v != "" {
			return v
		}
		if g[2] == "" {
			missing = append(missing, g[1])
		}
		return g[3]
	})
	if len(missing) > 0 {
		return "", fmt.Errorf("thiếu biến môi trường: %s", strings.Join(missing, ", "))
	}
	return out, nil
}

// stripComments drops whole-line comments so ${VAR} examples in them are ignored.
func stripComments(s string) string {
	lines := strings.Split(s, "\n")
	for i, l := range lines {
		if strings.HasPrefix(strings.TrimSpace(l), "#") {
			lines[i] = ""
		}
	}
	return strings.Join(lines, "\n")
}

// Load reads and validates an environment file. Relative paths resolve against
// the working directory.
func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	s, err := expandEnv(stripComments(string(b)))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	var c Config
	if err := yaml.UnmarshalWithOptions([]byte(s), &c, yaml.Strict()); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	c.defaults(path)
	return &c, c.validate()
}

func (c *Config) defaults(path string) {
	if c.Name == "" {
		c.Name = strings.TrimSuffix(filepath.Base(path), filepath.Ext(path))
	}
	def := func(p *string, v string) {
		if *p == "" {
			*p = v
		}
	}
	def(&c.Paths.Scenarios, "scenarios")
	def(&c.Paths.Flows, "flows")
	def(&c.Paths.Schemas, "schemas")
	def(&c.Paths.Reports, "reports")
	if c.Run.Workers <= 0 {
		c.Run.Workers = 4
	}
	if c.Run.MaxEvidence <= 0 {
		c.Run.MaxEvidence = 32 << 10
	}
	if c.Run.KeepRuns <= 0 {
		c.Run.KeepRuns = 200
	}
	for k, r := range c.Redis {
		def(&r.Mode, "standalone")
		c.Redis[k] = r
	}
}

func (c *Config) validate() error {
	for n, s := range c.Services {
		u, err := url.Parse(s.BaseURL)
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
			return fmt.Errorf("services.%s.base_url không hợp lệ: %q", n, s.BaseURL)
		}
	}
	for n, p := range c.Postgres {
		if p.DSN == "" {
			return fmt.Errorf("postgres.%s.dsn đang trống", n)
		}
	}
	for n, r := range c.Redis {
		if r.Mode != "standalone" && r.Mode != "cluster" {
			return fmt.Errorf("redis.%s.mode phải là standalone hoặc cluster", n)
		}
		if len(r.Addrs) == 0 {
			return fmt.Errorf("redis.%s.addrs đang trống", n)
		}
		if r.Mode == "cluster" && r.DB != 0 {
			return fmt.Errorf("redis.%s: redis cluster chỉ có db 0", n)
		}
	}
	for n, k := range c.Kafka {
		if len(k.Brokers) == 0 {
			return fmt.Errorf("kafka.%s.brokers đang trống", n)
		}
		if k.SASL != nil && !slices.Contains([]string{"plain", "scram-sha-256", "scram-sha-512"}, k.SASL.Mechanism) {
			return fmt.Errorf("kafka.%s.sasl.mechanism không hỗ trợ: %q", n, k.SASL.Mechanism)
		}
	}
	return nil
}

// Secrets returns literal values that must never appear in evidence.
func (c *Config) Secrets() []string {
	var out []string
	add := func(s string) {
		if s != "" {
			out = append(out, s)
		}
	}
	for _, p := range c.Postgres {
		if u, err := url.Parse(p.DSN); err == nil && u.User != nil {
			pw, _ := u.User.Password()
			add(pw)
		}
		if i := strings.Index(p.DSN, "password="); i >= 0 {
			if f := strings.Fields(p.DSN[i+9:]); len(f) > 0 {
				add(strings.Trim(f[0], "'"))
			}
		}
	}
	for _, r := range c.Redis {
		add(r.Password)
	}
	for _, k := range c.Kafka {
		if k.SASL != nil {
			add(k.SASL.Password)
		}
	}
	for _, s := range c.Services {
		for h, v := range s.Headers {
			if l := strings.ToLower(h); strings.Contains(l, "auth") || strings.Contains(l, "key") || strings.Contains(l, "token") {
				add(v)
			}
		}
	}
	return out
}
