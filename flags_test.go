package main

import "testing"

func TestValidateBodyLimit(t *testing.T) {
	tests := []struct {
		name    string
		n       int
		wantErr bool
	}{
		{name: "negative", n: -1, wantErr: true},
		{name: "zero", n: 0, wantErr: true},
		{name: "one", n: 1, wantErr: false},
		{name: "default", n: defaultBodyLimit, wantErr: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateBodyLimit(tt.n)
			if (err != nil) != tt.wantErr {
				t.Fatalf("validateBodyLimit(%d) error = %v, wantErr %v", tt.n, err, tt.wantErr)
			}
		})
	}
}
