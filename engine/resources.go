package engine

import (
	"fmt"
	"math"
)

type Resource int

const (
	CPU Resource = iota
	Memory
	GPU
	NumResources
)

const Unlimited int64 = math.MaxInt64

type Vector [NumResources]int64

func (r Resource) String() string {
	switch r {
	case CPU:
		return "cpu"
	case Memory:
		return "memory"
	case GPU:
		return "gpu"
	}
	return fmt.Sprintf("resource(%d)", int(r))
}

func UnlimitedVector() Vector {
	var v Vector
	for r := range v {
		v[r] = Unlimited
	}
	return v
}

func (v Vector) Add(o Vector) Vector {
	for r := range v {
		if o[r] > 0 && v[r] > Unlimited-o[r] {
			v[r] = Unlimited
			continue
		}
		v[r] += o[r]
	}
	return v
}

func (v Vector) Sub(o Vector) Vector {
	for r := range v {
		v[r] -= o[r]
	}
	return v
}

func (v Vector) LessEq(o Vector) bool {
	for r := range v {
		if v[r] > o[r] {
			return false
		}
	}
	return true
}

func (v Vector) IsZero() bool {
	return v == Vector{}
}

func (v Vector) Max(o Vector) Vector {
	for r := range v {
		v[r] = max(v[r], o[r])
	}
	return v
}

func (v Vector) String() string {
	return fmt.Sprintf("cpu=%dm memory=%d gpu=%d", v[CPU], v[Memory], v[GPU])
}
