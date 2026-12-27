package timecache

import (
	"testing"
	"time"
)

func TestTimeCacheRemove(t *testing.T) {
	for _, strategy := range []Strategy{Strategy_FirstSeen, Strategy_LastSeen} {
		synctestTest(t, func(t *testing.T) {
			tc := NewTimeCacheWithStrategy(strategy, time.Minute)
			defer tc.Done()

			tc.Add("test")
			tc.Remove("test")
			if tc.Has("test") {
				t.Fatal("should have removed this key")
			}
			if !tc.Add("test") {
				t.Fatal("should be able to add the key again")
			}
		})
	}
}
