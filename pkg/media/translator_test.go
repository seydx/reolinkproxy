package media

import (
	"bytes"
	"testing"
)

func TestSplitAnnexB(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		in   []byte
		want [][]byte
	}{
		"empty":            {nil, nil},
		"no start code":    {[]byte{1, 2, 3}, [][]byte{{1, 2, 3}}},
		"both code sizes":  {[]byte{0, 0, 0, 1, 7, 8, 0, 0, 1, 9}, [][]byte{{7, 8}, {9}}},
		"bytes before":     {[]byte{5, 0, 0, 1, 7}, [][]byte{{7}}},
		"zeros inside":     {[]byte{0, 0, 1, 7, 0, 0, 2, 0, 0, 0, 1, 8}, [][]byte{{7, 0, 0, 2}, {8}}},
		"empty unit":       {[]byte{0, 0, 1, 0, 0, 1, 7}, [][]byte{{7}}},
		"cut off at start": {[]byte{0, 0, 1, 7, 0, 0, 1}, [][]byte{{7}}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got := SplitAnnexB(tt.in)
			if len(got) != len(tt.want) {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
			for i := range got {
				if !bytes.Equal(got[i], tt.want[i]) {
					t.Fatalf("got %v, want %v", got, tt.want)
				}
			}
		})
	}
}
