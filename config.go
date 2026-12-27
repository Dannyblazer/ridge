package main

import (
	"bytes"
	"fmt"
	"os"
	"regexp"
	"time"

	"gopkg.in/yaml.v3"
)

type Step struct {
	Name     string            `yaml:"name"`
	Method   string            `yaml:"method"`
	Path     string            `yaml:"path"`
	Headers  map[string]string `yaml:"headers"`
	Payload  string            `yaml:"payload"`
	Expect   struct {
		Status   int    `yaml:"status"`
		Contains string `yaml:"contains"`
	} `yaml:"expect"`
	Extract  map[string]string `yaml:"extract"` // variable -> dot path in JSON
	Parallel bool              `yaml:"parallel"`
	SlowMS   float64           `yaml:"slow_threshold_ms"`
	ThinkMS  int               `yaml:"think_time_ms"`
}

type Flow struct {
	Name         string        `yaml:"name"`
	AppSize      int           `yaml:"app_size"`
	RequiresAuth bool          `yaml:"requires_auth"`
	StartOffset  time.Duration `yaml:"start_offset"`
	Steps        []Step        `yaml:"steps"`
}

type Config struct {
	BaseURL        string        `yaml:"base_url"`
	Environment    string        `yaml:"environment"`
	MaxConcurrency int           `yaml:"max_concurrency"`
	MaxRPS         int           `yaml:"max_rps"`
	MaxWait        time.Duration `yaml:"max_wait"`
	Timeout        time.Duration `yaml:"timeout"`
	RampUp         time.Duration `yaml:"ramp_up"`
	Seed           int           `yaml:"seed"`
	Spike          Spike         `yaml:"spike"`
	DataCSV        string        `yaml:"data_csv"`
	Cleanup        []Step        `yaml:"cleanup"`
	Auth           struct {
		Headers map[string]string `yaml:"headers"`
		Steps   []Step            `yaml:"steps"`
		Refresh []Step            `yaml:"refresh"`
	} `yaml:"auth"`
	Flows []Flow `yaml:"flows"`
}

var varRe = regexp.MustCompile(`\{\{(\w+)\}\}`)

func render(s string, vars map[string]string) string {
	return varRe.ReplaceAllStringFunc(s, func(m string) string { return vars[m[2:len(m)-2]] })
}

// groups splits steps into sets that are fired together.
func groups(steps []Step) (out [][]Step) {
	for _, s := range steps {
		if s.Parallel && len(out) > 0 {
			out[len(out)-1] = append(out[len(out)-1], s)
		} else {
			out = append(out, []Step{s})
		}
	}
	return out
}

func checkSteps(steps []Step) error {
	for _, g := range groups(steps) {
		made := map[string]bool{}
		for _, s := range g {
			if s.Name == "" || s.Method == "" || s.Path == "" || s.Expect.Status == 0 {
				return fmt.Errorf("step %q needs name, method, path and expect.status", s.Name)
			}
			for v := range s.Extract {
				made[v] = true
			}
		}
		for _, s := range g {
			text := s.Path + s.Payload + fmt.Sprint(s.Headers)
			for _, m := range varRe.FindAllStringSubmatch(text, -1) {
				if made[m[1]] {
					return fmt.Errorf("step %q uses %q, extracted in the same parallel group", s.Name, m[1])
				}
			}
		}
	}
	return nil
}

func loadConfig(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if err := validate(raw); err != nil {
		return nil, err
	}
	c := &Config{MaxConcurrency: 500, MaxWait: 5 * time.Second, Timeout: 30 * time.Second}
	d := yaml.NewDecoder(bytes.NewReader(raw))
	d.KnownFields(true)
	if err := d.Decode(c); err != nil {
		return nil, err
	}
	if c.BaseURL == "" || c.MaxRPS <= 0 || c.MaxConcurrency <= 0 || len(c.Flows) == 0 {
		return nil, fmt.Errorf("base_url, max_rps, max_concurrency and flows are required")
	}
	if err := checkSteps(c.Auth.Steps); err != nil {
		return nil, err
	}
	for _, steps := range [][]Step{c.Auth.Refresh, c.Cleanup} {
		if err := checkSteps(steps); err != nil {
			return nil, err
		}
	}
	for _, fl := range c.Flows {
		if fl.Name == "" || fl.AppSize <= 0 {
			return nil, fmt.Errorf("every flow needs a name and app_size")
		}
		if fl.RequiresAuth && len(c.Auth.Steps) == 0 {
			return nil, fmt.Errorf("flow %q requires auth but no login steps exist", fl.Name)
		}
		if err := checkSteps(fl.Steps); err != nil {
			return nil, err
		}
	}
	return c, nil
}
