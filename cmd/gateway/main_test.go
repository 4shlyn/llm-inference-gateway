package main

import "testing"

func TestConfiguredMaxConcurrentRequests(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		want    int
		wantErr bool
	}{
		{name: "default", want: defaultMaxConcurrentRequests},
		{name: "configured", value: "3", want: 3},
		{name: "zero", value: "0", wantErr: true},
		{name: "negative", value: "-1", wantErr: true},
		{name: "not a number", value: "many", wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("MAX_CONCURRENT_REQUESTS", test.value)

			got, err := configuredMaxConcurrentRequests()
			if test.wantErr {
				if err == nil {
					t.Fatal("configuredMaxConcurrentRequests error = nil, want an error")
				}
				return
			}
			if err != nil {
				t.Fatalf("configuredMaxConcurrentRequests: %v", err)
			}
			if got != test.want {
				t.Errorf("maximum = %d, want %d", got, test.want)
			}
		})
	}
}
