package client

import (
	"testing"
	"time"
)

func TestPgTimeConversion(t *testing.T) {
	tests := []struct {
		name     string
		goTime   time.Time
		wantSame bool
	}{
		{
			name:     "current time",
			goTime:   time.Now(),
			wantSame: true,
		},
		{
			name:     "epoch time",
			goTime:   time.Unix(0, 0),
			wantSame: true,
		},
		{
			name:     "future time",
			goTime:   time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC),
			wantSame: true,
		},
		{
			name:     "past time",
			goTime:   time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC),
			wantSame: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Convert to PG time and back
			pgTime := timeToPgTime(tt.goTime)
			gotTime := pgTimeToTime(pgTime)

			// Compare times (allow small difference due to precision)
			diff := tt.goTime.Sub(gotTime)
			if diff < 0 {
				diff = -diff
			}

			// Allow up to 1 microsecond difference due to precision
			if diff > time.Microsecond {
				t.Errorf("Time conversion roundtrip failed: got %v, want %v, diff %v", gotTime, tt.goTime, diff)
			}
		})
	}
}

func TestPgTimeToTime(t *testing.T) {
	tests := []struct {
		name   string
		pgTime int64
		want   time.Time
	}{
		{
			name:   "zero time",
			pgTime: 0,
			want:   time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC),
		},
		{
			name:   "positive offset",
			pgTime: 1000000, // 1 second after PG epoch
			want:   time.Date(2000, 1, 1, 0, 0, 1, 0, time.UTC),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := pgTimeToTime(tt.pgTime)

			// Compare with some tolerance for precision
			diff := tt.want.Sub(got)
			if diff < 0 {
				diff = -diff
			}

			if diff > time.Millisecond {
				t.Errorf("pgTimeToTime() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestTimeToPgTime(t *testing.T) {
	tests := []struct {
		name   string
		goTime time.Time
		want   int64
	}{
		{
			name:   "PG epoch",
			goTime: time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC),
			want:   0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := timeToPgTime(tt.goTime)

			// Allow small difference due to precision
			diff := got - tt.want
			if diff < 0 {
				diff = -diff
			}

			// Within 1 millisecond
			if diff > 1000 {
				t.Errorf("timeToPgTime() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestJoinOptions(t *testing.T) {
	tests := []struct {
		name    string
		options []string
		want    string
	}{
		{
			name:    "empty options",
			options: []string{},
			want:    "",
		},
		{
			name:    "single option",
			options: []string{"proto_version '1'"},
			want:    "proto_version '1'",
		},
		{
			name:    "multiple options",
			options: []string{"proto_version '1'", "publication_names 'pub'"},
			want:    "proto_version '1', publication_names 'pub'",
		},
		{
			name:    "three options",
			options: []string{"opt1", "opt2", "opt3"},
			want:    "opt1, opt2, opt3",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := joinOptions(tt.options)
			if got != tt.want {
				t.Errorf("joinOptions() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestCDCMessageType(t *testing.T) {
	tests := []struct {
		name     string
		msgType  CDCMessageType
		expected int
	}{
		{
			name:     "data message type",
			msgType:  CDCMessageTypeData,
			expected: 0,
		},
		{
			name:     "keepalive message type",
			msgType:  CDCMessageTypeKeepalive,
			expected: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if int(tt.msgType) != tt.expected {
				t.Errorf("CDCMessageType = %d, want %d", tt.msgType, tt.expected)
			}
		})
	}
}
