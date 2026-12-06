package engine

import "testing"

func TestVectorArithmetic(t *testing.T) {
	a := Vector{1000, 2048, 2}
	b := Vector{500, 1024, 1}
	tests := []struct {
		name string
		got  Vector
		want Vector
	}{
		{"add", a.Add(b), Vector{1500, 3072, 3}},
		{"sub", a.Sub(b), Vector{500, 1024, 1}},
		{"max", Vector{1, 5, 0}.Max(Vector{3, 2, 0}), Vector{3, 5, 0}},
		{"add saturates", Vector{Unlimited - 1, 0, 1}.Add(Vector{5, 0, 1}), Vector{Unlimited, 0, 2}},
		{"unlimited plus unlimited", UnlimitedVector().Add(UnlimitedVector()), UnlimitedVector()},
		{"nominal plus unlimited", Vector{8, 8, 8}.Add(UnlimitedVector()), UnlimitedVector()},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.got != tc.want {
				t.Errorf("got %v, want %v", tc.got, tc.want)
			}
		})
	}
}

func TestVectorPredicates(t *testing.T) {
	tests := []struct {
		name string
		got  bool
		want bool
	}{
		{"equal is less-equal", Vector{1, 2, 3}.LessEq(Vector{1, 2, 3}), true},
		{"one component over", Vector{1, 3, 3}.LessEq(Vector{1, 2, 3}), false},
		{"anything under unlimited", Vector{1 << 62, 0, 0}.LessEq(UnlimitedVector()), true},
		{"zero", Vector{}.IsZero(), true},
		{"nonzero", Vector{0, 0, 1}.IsZero(), false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.got != tc.want {
				t.Errorf("got %v, want %v", tc.got, tc.want)
			}
		})
	}
}

func TestVectorString(t *testing.T) {
	got := Vector{1500, 1024, 2}.String()
	want := "cpu=1500m memory=1024 gpu=2"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
