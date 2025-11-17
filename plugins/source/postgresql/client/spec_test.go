package client

import (
	"testing"
	"time"

	"github.com/cloudquery/plugin-sdk/v4/configtype"
)

func TestSpec_SetDefaults(t *testing.T) {
	tests := []struct {
		name string
		spec Spec
		want Spec
	}{
		{
			name: "sets default batch size",
			spec: Spec{ConnectionString: "test"},
			want: Spec{
				ConnectionString: "test",
				BatchSize:        10000,
				BatchTimeout:     configtype.NewDuration(60 * time.Second),
				Schemas:          []string{},
				Tables:           []string{},
				SkipTables:       []string{},
			},
		},
		{
			name: "sets CDC defaults when enabled",
			spec: Spec{
				ConnectionString: "test",
				CDCConfig: &CDCConfig{
					Enabled: true,
				},
			},
			want: Spec{
				ConnectionString: "test",
				BatchSize:        10000,
				BatchTimeout:     configtype.NewDuration(60 * time.Second),
				Schemas:          []string{},
				Tables:           []string{},
				SkipTables:       []string{},
				CDCConfig: &CDCConfig{
					Enabled:           true,
					Plugin:            "pgoutput",
					HeartbeatInterval: configtype.NewDuration(10 * time.Second),
					PollInterval:      configtype.NewDuration(30 * time.Second),
				},
			},
		},
		{
			name: "preserves custom CDC values",
			spec: Spec{
				ConnectionString: "test",
				CDCConfig: &CDCConfig{
					Enabled:           true,
					Plugin:            "wal2json",
					HeartbeatInterval: configtype.NewDuration(5 * time.Second),
					PollInterval:      configtype.NewDuration(15 * time.Second),
				},
			},
			want: Spec{
				ConnectionString: "test",
				BatchSize:        10000,
				BatchTimeout:     configtype.NewDuration(60 * time.Second),
				Schemas:          []string{},
				Tables:           []string{},
				SkipTables:       []string{},
				CDCConfig: &CDCConfig{
					Enabled:           true,
					Plugin:            "wal2json",
					HeartbeatInterval: configtype.NewDuration(5 * time.Second),
					PollInterval:      configtype.NewDuration(15 * time.Second),
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := tt.spec
			spec.SetDefaults()

			if spec.BatchSize != tt.want.BatchSize {
				t.Errorf("BatchSize = %v, want %v", spec.BatchSize, tt.want.BatchSize)
			}
			if spec.CDCConfig != nil && tt.want.CDCConfig != nil {
				if spec.CDCConfig.Plugin != tt.want.CDCConfig.Plugin {
					t.Errorf("CDCConfig.Plugin = %v, want %v", spec.CDCConfig.Plugin, tt.want.CDCConfig.Plugin)
				}
			}
		})
	}
}

func TestSpec_Validate(t *testing.T) {
	tests := []struct {
		name    string
		spec    Spec
		wantErr bool
		errMsg  string
	}{
		{
			name: "valid basic spec",
			spec: Spec{
				ConnectionString: "postgres://localhost/test",
			},
			wantErr: false,
		},
		{
			name:    "missing connection string",
			spec:    Spec{},
			wantErr: true,
			errMsg:  "`connection_string` is required",
		},
		{
			name: "valid CDC config",
			spec: Spec{
				ConnectionString: "postgres://localhost/test",
				CDCConfig: &CDCConfig{
					Enabled: true,
					Plugin:  "pgoutput",
				},
			},
			wantErr: false,
		},
		{
			name: "invalid CDC plugin",
			spec: Spec{
				ConnectionString: "postgres://localhost/test",
				CDCConfig: &CDCConfig{
					Enabled: true,
					Plugin:  "invalid",
				},
			},
			wantErr: true,
			errMsg:  "`cdc_config.plugin` must be either 'pgoutput' or 'wal2json'",
		},
		{
			name: "invalid LSN format",
			spec: Spec{
				ConnectionString: "postgres://localhost/test",
				CDCConfig: &CDCConfig{
					Enabled:  true,
					Plugin:   "pgoutput",
					StartLSN: "invalid",
				},
			},
			wantErr: true,
			errMsg:  "`cdc_config.start_lsn` must be in format '0/12345678'",
		},
		{
			name: "valid LSN format",
			spec: Spec{
				ConnectionString: "postgres://localhost/test",
				CDCConfig: &CDCConfig{
					Enabled:  true,
					Plugin:   "pgoutput",
					StartLSN: "0/12345678",
				},
			},
			wantErr: false,
		},
		{
			name: "cannot enable both incremental and CDC",
			spec: Spec{
				ConnectionString: "postgres://localhost/test",
				IncrementalConfig: &IncrementalConfig{
					CursorColumn: "updated_at",
				},
				CDCConfig: &CDCConfig{
					Enabled: true,
					Plugin:  "pgoutput",
				},
			},
			wantErr: true,
			errMsg:  "cannot enable both `incremental_config` and `cdc_config` simultaneously",
		},
		{
			name: "incremental config missing cursor column",
			spec: Spec{
				ConnectionString: "postgres://localhost/test",
				IncrementalConfig: &IncrementalConfig{
					CursorColumn: "",
				},
			},
			wantErr: true,
			errMsg:  "`incremental_config.cursor_column` is required when incremental_config is set",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := tt.spec
			spec.SetDefaults()
			err := spec.Validate()

			if tt.wantErr {
				if err == nil {
					t.Errorf("Validate() error = nil, want error containing %q", tt.errMsg)
					return
				}
				if err.Error() != tt.errMsg {
					t.Errorf("Validate() error = %q, want %q", err.Error(), tt.errMsg)
				}
			} else {
				if err != nil {
					t.Errorf("Validate() unexpected error = %v", err)
				}
			}
		})
	}
}

func TestCDCConfig_Defaults(t *testing.T) {
	spec := Spec{
		ConnectionString: "test",
		CDCConfig: &CDCConfig{
			Enabled: true,
		},
	}

	spec.SetDefaults()

	if spec.CDCConfig.Plugin != "pgoutput" {
		t.Errorf("Plugin = %v, want pgoutput", spec.CDCConfig.Plugin)
	}
	if spec.CDCConfig.HeartbeatInterval.Duration() != 10*time.Second {
		t.Errorf("HeartbeatInterval = %v, want 10s", spec.CDCConfig.HeartbeatInterval.Duration())
	}
	if spec.CDCConfig.PollInterval.Duration() != 30*time.Second {
		t.Errorf("PollInterval = %v, want 30s", spec.CDCConfig.PollInterval.Duration())
	}
}
