package execute

import "testing"

func TestIsRateLimit(t *testing.T) {
	cases := map[string]bool{
		`failed to expand pvc with rpc error: code = Internal desc = Could not resize volume "vol-0d95e39e832441972": rpc error: code = Internal desc = Could not modify volume "vol-0d95e39e832441972": volume "vol-0d95e39e832441972" in OPTIMIZING state, cannot currently modify`: true,
		"rpc error: VolumeModificationRateExceeded: you've reached the maximum modification rate per volume limit; wait at least 6 hours":                                                                                                                                             true,
		"rpc error: code = Internal desc = timed out waiting for volume": false,
	}
	for msg, want := range cases {
		if got := IsRateLimit(msg); got != want {
			t.Errorf("IsRateLimit(%q) = %v, want %v", msg, got, want)
		}
	}
}
