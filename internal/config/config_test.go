package config

import (
	"reflect"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestLoadConfigWithoutTasks(t *testing.T) {
	tests := []struct {
		name        string
		commonPath  string
		environment string
		setupEnv    func()
		cleanupEnv  func()
		wantErr     bool
	}{
		{
			name:        "valid config without tasks",
			commonPath:  "../../examples/config-common.yaml",
			environment: "test",
			setupEnv: func() {
				t.Setenv("DATABASE_DSN", "user:pass@tcp(localhost:3306)/test")
			},
			wantErr: false,
		},
		{
			name:        "missing DSN environment variable",
			commonPath:  "../../examples/config-common.yaml",
			environment: "test",
			setupEnv: func() {
				// Explicitly unset DATABASE_DSN
				t.Setenv("DATABASE_DSN", "")
			},
			wantErr: true,
		},
		{
			name:        "invalid common config path",
			commonPath:  "nonexistent.yaml",
			environment: "test",
			setupEnv: func() {
				t.Setenv("DATABASE_DSN", "user:pass@tcp(localhost:3306)/test")
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.setupEnv()
			if tt.cleanupEnv != nil {
				defer tt.cleanupEnv()
			}

			cfg, err := LoadConfigWithoutTasks(tt.commonPath, tt.environment)
			if (err != nil) != tt.wantErr {
				t.Errorf("LoadConfigWithoutTasks() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			if !tt.wantErr {
				if cfg == nil {
					t.Error("LoadConfigWithoutTasks() returned nil config")
					return
				}
				if len(cfg.Queries) != 0 {
					t.Errorf("LoadConfigWithoutTasks() queries should be empty, got %d queries", len(cfg.Queries))
				}
				if cfg.Environment != tt.environment {
					t.Errorf("LoadConfigWithoutTasks() environment = %v, want %v", cfg.Environment, tt.environment)
				}
			}
		})
	}
}

func TestPtOscThresholdEnvironmentVariable(t *testing.T) {
	tests := []struct {
		name          string
		commonPath    string
		envValue      string
		expectedValue int64
		setupEnv      func(string)
		cleanupEnv    func()
		wantErr       bool
	}{
		{
			name:          "PT_OSC_THRESHOLD environment variable override",
			commonPath:    "../../examples/config-common.yaml",
			envValue:      "5000",
			expectedValue: 5000,
			setupEnv: func(value string) {
				t.Setenv("DATABASE_DSN", "user:pass@tcp(localhost:3306)/test")
				t.Setenv("PT_OSC_THRESHOLD", value)
			},
			wantErr: false,
		},
		{
			name:       "invalid PT_OSC_THRESHOLD value",
			commonPath: "../../examples/config-common.yaml",
			envValue:   "invalid",
			setupEnv: func(value string) {
				t.Setenv("DATABASE_DSN", "user:pass@tcp(localhost:3306)/test")
				t.Setenv("PT_OSC_THRESHOLD", value)
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.setupEnv(tt.envValue)
			if tt.cleanupEnv != nil {
				defer tt.cleanupEnv()
			}

			cfg, err := LoadConfigWithoutTasks(tt.commonPath, "test")
			if (err != nil) != tt.wantErr {
				t.Errorf("LoadConfigWithoutTasks() error = %v, wantErr %v", err, tt.wantErr)
				return
			}

			if !tt.wantErr && tt.expectedValue > 0 {
				if cfg.Common.PtOscThreshold != tt.expectedValue {
					t.Errorf("PtOscThreshold = %v, want %v", cfg.Common.PtOscThreshold, tt.expectedValue)
				}
			}
		})
	}
}

func TestPtOscLoadThresholds(t *testing.T) {
	config := &CommonConfig{}
	err := yaml.Unmarshal([]byte(`
pt_osc:
  max_load: "Threads_running=25,Threads_connected:120"
  critical_load: "Threads_running=50"
`), config)
	if err != nil {
		t.Fatalf("Failed to unmarshal YAML: %v", err)
	}

	const want = "Threads_running=25,Threads_connected:120"
	if config.PtOsc.MaxLoad != want {
		t.Errorf("MaxLoad = %q, want %q", config.PtOsc.MaxLoad, want)
	}

	const criticalWant = "Threads_running=50"
	if config.PtOsc.CriticalLoad != criticalWant {
		t.Errorf("CriticalLoad = %q, want %q", config.PtOsc.CriticalLoad, criticalWant)
	}
}

func TestDisableAnalyzeTable(t *testing.T) {
	tests := []struct {
		name      string
		yamlData  string
		wantValue bool
	}{
		{
			name: "disable_analyze_table not specified - defaults to false (enabled)",
			yamlData: `
pt_osc:
  charset: utf8mb4
pt_osc_threshold: 1000
`,
			wantValue: false,
		},
		{
			name: "disable_analyze_table explicitly set to true (disabled)",
			yamlData: `
pt_osc:
  charset: utf8mb4
pt_osc_threshold: 1000
disable_analyze_table: true
`,
			wantValue: true,
		},
		{
			name: "disable_analyze_table explicitly set to false (enabled)",
			yamlData: `
pt_osc:
  charset: utf8mb4
pt_osc_threshold: 1000
disable_analyze_table: false
`,
			wantValue: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := &CommonConfig{}
			err := yaml.Unmarshal([]byte(tt.yamlData), config)
			if err != nil {
				t.Fatalf("Failed to unmarshal YAML: %v", err)
			}

			if config.DisableAnalyzeTable != tt.wantValue {
				t.Errorf("DisableAnalyzeTable = %v, want %v", config.DisableAnalyzeTable, tt.wantValue)
			}
		})
	}
}

func TestAuroraReplicaCheckConfig(t *testing.T) {
	tests := []struct {
		name              string
		yamlData          string
		wantEnabled       bool
		wantMaxLagMs      float64
		wantCheckInterval string
		wantPauseFilePath string
	}{
		{
			name: "aurora_replica_check not specified - defaults",
			yamlData: `
pt_osc:
  charset: utf8mb4
`,
			wantEnabled:       false,
			wantMaxLagMs:      0,
			wantCheckInterval: "",
			wantPauseFilePath: "",
		},
		{
			name: "aurora_replica_check fully specified",
			yamlData: `
pt_osc:
  aurora_replica_check:
    enabled: true
    max_lag_ms: 1500
    check_interval: 10s
    pause_file_path: /tmp/alterguard-ptosc-pause
`,
			wantEnabled:       true,
			wantMaxLagMs:      1500,
			wantCheckInterval: "10s",
			wantPauseFilePath: "/tmp/alterguard-ptosc-pause",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := &CommonConfig{}
			err := yaml.Unmarshal([]byte(tt.yamlData), config)
			if err != nil {
				t.Fatalf("Failed to unmarshal YAML: %v", err)
			}

			got := config.PtOsc.AuroraReplicaCheck
			if got.Enabled != tt.wantEnabled {
				t.Errorf("Enabled = %v, want %v", got.Enabled, tt.wantEnabled)
			}
			if got.MaxLagMs != tt.wantMaxLagMs {
				t.Errorf("MaxLagMs = %v, want %v", got.MaxLagMs, tt.wantMaxLagMs)
			}
			if got.CheckInterval != tt.wantCheckInterval {
				t.Errorf("CheckInterval = %v, want %v", got.CheckInterval, tt.wantCheckInterval)
			}
			if got.PauseFilePath != tt.wantPauseFilePath {
				t.Errorf("PauseFilePath = %v, want %v", got.PauseFilePath, tt.wantPauseFilePath)
			}
		})
	}
}

func TestNoCheckUniqueKeyChange(t *testing.T) {
	tests := []struct {
		name      string
		yamlData  string
		wantValue bool
	}{
		{
			name: "no_check_unique_key_change not specified - defaults to false",
			yamlData: `
pt_osc:
  charset: utf8mb4
pt_osc_threshold: 1000
`,
			wantValue: false,
		},
		{
			name: "no_check_unique_key_change explicitly set to true",
			yamlData: `
pt_osc:
  charset: utf8mb4
  no_check_unique_key_change: true
pt_osc_threshold: 1000
`,
			wantValue: true,
		},
		{
			name: "no_check_unique_key_change explicitly set to false",
			yamlData: `
pt_osc:
  charset: utf8mb4
  no_check_unique_key_change: false
pt_osc_threshold: 1000
`,
			wantValue: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := &CommonConfig{}
			err := yaml.Unmarshal([]byte(tt.yamlData), config)
			if err != nil {
				t.Fatalf("Failed to unmarshal YAML: %v", err)
			}

			if config.PtOsc.NoCheckUniqueKeyChange != tt.wantValue {
				t.Errorf("NoCheckUniqueKeyChange = %v, want %v", config.PtOsc.NoCheckUniqueKeyChange, tt.wantValue)
			}
		})
	}
}

func TestBinlogReplicaDSNs(t *testing.T) {
	tests := []struct {
		name     string
		envValue string
		want     []string
	}{
		{
			name:     "not set",
			envValue: "",
			want:     []string{},
		},
		{
			name:     "single DSN",
			envValue: "user:pass@tcp(cluster-b:3306)/test",
			want:     []string{"user:pass@tcp(cluster-b:3306)/test"},
		},
		{
			name:     "multiple DSNs with spaces and empty elements",
			envValue: " user:pass@tcp(cluster-b:3306)/test , ,user:pass@tcp(cluster-c:3306)/test,",
			want: []string{
				"user:pass@tcp(cluster-b:3306)/test",
				"user:pass@tcp(cluster-c:3306)/test",
			},
		},
	}

	loaders := map[string]func() (*Config, error){
		"LoadConfigWithEnvironment": func() (*Config, error) {
			return LoadConfigWithEnvironment("../../examples/config-common.yaml", "../../examples/tasks.yaml", "test")
		},
		"LoadConfigWithoutTasks": func() (*Config, error) {
			return LoadConfigWithoutTasks("../../examples/config-common.yaml", "test")
		},
		"LoadConfigWithStdinAndEnvironment": func() (*Config, error) {
			return LoadConfigWithStdinAndEnvironment("../../examples/config-common.yaml", "../../examples/tasks.yaml", false, "test")
		},
	}

	for _, tt := range tests {
		for loaderName, load := range loaders {
			t.Run(tt.name+"/"+loaderName, func(t *testing.T) {
				t.Setenv("DATABASE_DSN", "user:pass@tcp(localhost:3306)/test")
				t.Setenv("BINLOG_REPLICA_DSNS", tt.envValue)

				cfg, err := load()
				if err != nil {
					t.Fatalf("%s() error = %v", loaderName, err)
				}
				if !reflect.DeepEqual(cfg.BinlogReplicaDSNs, tt.want) {
					t.Errorf("BinlogReplicaDSNs = %#v, want %#v", cfg.BinlogReplicaDSNs, tt.want)
				}
			})
		}
	}
}

func TestParseQueriesFromReader(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    []string
		wantErr bool
	}{
		{
			name: "multi-line CREATE TABLE with inline comments",
			input: "CREATE TABLE `import_jobs` (\n" +
				"  `id` bigint NOT NULL AUTO_INCREMENT,\n" +
				"  `file_path` varchar(1024) NOT NULL COMMENT 'path -- not a comment', -- @renamed from=old_path\n" +
				"  `status` tinyint NOT NULL,\n" +
				"  PRIMARY KEY (`id`)\n" +
				") ENGINE=InnoDB;\n",
			want: []string{"CREATE TABLE `import_jobs` (\n" +
				"`id` bigint NOT NULL AUTO_INCREMENT,\n" +
				"`file_path` varchar(1024) NOT NULL COMMENT 'path -- not a comment', -- @renamed from=old_path\n" +
				"`status` tinyint NOT NULL,\n" +
				"PRIMARY KEY (`id`)\n" +
				") ENGINE=InnoDB"},
		},
		{
			name:  "ALTER with inline comment followed by comma-leading line",
			input: "ALTER TABLE users ADD COLUMN a int -- x\n, ADD COLUMN b int;\n",
			want:  []string{"ALTER TABLE users ADD COLUMN a int -- x\n, ADD COLUMN b int"},
		},
		{
			name: "mysqldef dry-run output",
			input: "-- dry run --\nBEGIN;\n" +
				"ALTER TABLE `users` ADD COLUMN `age` int;\n" +
				"COMMIT;\n" +
				"-- Skipped: DROP TABLE `old_users`;\n",
			want: []string{"ALTER TABLE `users` ADD COLUMN `age` int"},
		},
		{
			name:  "comment lines in the middle of a statement are skipped",
			input: "ALTER TABLE users\n  -- indented comment\n# hash comment\nADD COLUMN a int;\n",
			want:  []string{"ALTER TABLE users\nADD COLUMN a int"},
		},
		{
			name:  "multiple statements and trailing statement without semicolon",
			input: "ALTER TABLE users ADD COLUMN a int;\nALTER TABLE orders ADD COLUMN b int;\nALTER TABLE items ADD COLUMN c int\n",
			want: []string{
				"ALTER TABLE users ADD COLUMN a int",
				"ALTER TABLE orders ADD COLUMN b int",
				"ALTER TABLE items ADD COLUMN c int",
			},
		},
		{
			name:    "comment-only input",
			input:   "-- Nothing is modified --\n",
			wantErr: true,
		},
		{
			name:    "empty input",
			input:   "",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseQueriesFromReader(strings.NewReader(tt.input))
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got %v", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}
