package nfs

import "testing"

func TestPlanReadAtCases(t *testing.T) {
	const mb = 1 << 20
	cases := []struct {
		name string
		off  int64
		in   readPlanInputs
		want readPlan
	}{{
		name: "inside the contiguous prefix -> spool",
		off:  5 * mb,
		in:   readPlanInputs{contiguousEnd: 10 * mb, writtenEnd: 10 * mb},
		want: planSpool,
	}, {
		name: "in-flight hole above cend with an active writer -> hold",
		off:  12 * mb,
		in:   readPlanInputs{contiguousEnd: 10 * mb, writtenEnd: 20 * mb, writerActive: true},
		want: planHold,
	}, {
		name: "same hole but the writer went silent -> EOF, take the partial",
		off:  12 * mb,
		in:   readPlanInputs{contiguousEnd: 10 * mb, writtenEnd: 20 * mb, writerActive: false},
		want: planEOF,
	}, {
		name: "past the high-water mark -> EOF",
		off:  30 * mb,
		in:   readPlanInputs{contiguousEnd: 10 * mb, writtenEnd: 20 * mb, writerActive: true},
		want: planEOF,
	}, {
		name: "._ sidecar reads up to writtenEnd and never holds (#100, the 73s stall)",
		off:  12 * mb,
		in: readPlanInputs{contiguousEnd: 10 * mb, writtenEnd: 20 * mb,
			writerActive: true, isAppleDouble: true},
		want: planSpool,
	}, {
		name: "._ sidecar past writtenEnd -> EOF, never a hold",
		off:  30 * mb,
		in: readPlanInputs{contiguousEnd: 10 * mb, writtenEnd: 20 * mb,
			writerActive: true, isAppleDouble: true},
		want: planEOF,
	}, {
		name: "negative offset -> EOF rather than a spool read",
		off:  -1,
		in:   readPlanInputs{contiguousEnd: 10 * mb, writtenEnd: 10 * mb},
		want: planEOF,
	}}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := planReadAt(tc.off, tc.in); got != tc.want {
				t.Errorf("planReadAt(%d) = %s, want %s", tc.off, got, tc.want)
			}
		})
	}
}
