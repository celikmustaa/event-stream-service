package buffer

import (
	"reflect"
	"testing"
)

type testItem struct {
	timestamp int64
	value     string
}

func (i testItem) GetTimestamp() int64 {
	return i.timestamp
}

func TestReorderBuffer_TableDriven(t *testing.T) {
	testCases := []struct {
		name              string
		initialItems      []testItem
		cutoff            int64
		expectedFlushed   []testItem
		expectedRemaining int
	}{
		{
			name: "should flush and sort multiple items correctly",
			initialItems: []testItem{
				{timestamp: 200, value: "C"},
				{timestamp: 100, value: "A"},
				{timestamp: 300, value: "D"},
				{timestamp: 150, value: "B"},
			},
			cutoff: 200,
			expectedFlushed: []testItem{
				{timestamp: 100, value: "A"},
				{timestamp: 150, value: "B"},
				{timestamp: 200, value: "C"},
			},
			expectedRemaining: 1,
		},
		{
			name: "should return an empty slice when no items meet the cutoff",
			initialItems: []testItem{
				{timestamp: 200, value: "A"},
				{timestamp: 300, value: "B"},
			},
			cutoff:            100,
			expectedFlushed:   []testItem{},
			expectedRemaining: 2,
		},
		{
			name:              "should handle an empty initial buffer",
			initialItems:      []testItem{},
			cutoff:            100,
			expectedFlushed:   []testItem{},
			expectedRemaining: 0,
		},
		{
			name: "should flush all items if cutoff is high enough",
			initialItems: []testItem{
				{timestamp: 200, value: "B"},
				{timestamp: 100, value: "A"},
			},
			cutoff: 999,
			expectedFlushed: []testItem{
				{timestamp: 100, value: "A"},
				{timestamp: 200, value: "B"},
			},
			expectedRemaining: 0,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			buffer := NewReorderBuffer[testItem]()
			for _, item := range tc.initialItems {
				buffer.Add(item)
			}

			flushed := buffer.Flush(tc.cutoff)

			// A nil slice from the function and an empty slice in the test case
			// are functionally equivalent. We check lengths first to avoid
			// reflect.DeepEqual's strict nil vs. empty slice distinction.
			if len(flushed) != len(tc.expectedFlushed) {
				t.Fatalf("length of flushed items does not match. got %d, want %d", len(flushed), len(tc.expectedFlushed))
			}
			// Only perform a deep equal if there are actually items to compare.
			if len(flushed) > 0 && !reflect.DeepEqual(flushed, tc.expectedFlushed) {
				t.Errorf("flushed items do not match expected. got %+v, want %+v", flushed, tc.expectedFlushed)
			}

			if size := buffer.Size(); size != tc.expectedRemaining {
				t.Errorf("remaining items in buffer do not match expected. got %d, want %d", size, tc.expectedRemaining)
			}
		})
	}
}
