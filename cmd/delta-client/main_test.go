package main

import "testing"

func TestNormalizeUpstream(t *testing.T) {
	cases := []struct {
		raw  string
		want string
		ok   bool
	}{
		{"10.0.0.5:8443", "https://10.0.0.5:8443", true},
		{"https://delta-server.example:8443", "https://delta-server.example:8443", true},
		{"https://[::1]:8443", "https://[::1]:8443", true},
		{"http://10.0.0.5:8443", "", false},
		{"10.0.0.5:8443/path", "https://10.0.0.5:8443/path", true},
		{"https://10.0.0.5:8443/?x=1", "", false},
		{"", "", false},
	}
	for _, tc := range cases {
		got, err := normalizeUpstream(tc.raw)
		if tc.ok != (err == nil) {
			t.Errorf("normalizeUpstream(%q) err=%v, want ok=%v", tc.raw, err, tc.ok)
			continue
		}
		if tc.ok && got != tc.want {
			t.Errorf("normalizeUpstream(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}
}
