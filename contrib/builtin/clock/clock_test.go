package clock_test

import (
	"testing"
	"time"

	"github.com/deeplooplabs/igniti/contrib/builtin/clock"
)

func TestFake_NowAndAdvance(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	f := clock.NewFake(base)

	if got := f.Now(); !got.Equal(base) {
		t.Fatalf("Now() = %v, want %v", got, base)
	}

	f.Advance(90 * time.Second)
	if got, want := f.Now(), base.Add(90*time.Second); !got.Equal(want) {
		t.Fatalf("Now() = %v, want %v", got, want)
	}
}

func TestFake_AfterFiresOnAdvance(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	f := clock.NewFake(base)

	ch := f.After(10 * time.Second)

	select {
	case <-ch:
		t.Fatal("未到期就触发了")
	default:
	}

	f.Advance(9 * time.Second)
	select {
	case <-ch:
		t.Fatal("提前触发了")
	default:
	}

	f.Advance(time.Second)
	select {
	case got := <-ch:
		if !got.Equal(base.Add(10 * time.Second)) {
			t.Errorf("唤醒时间 = %v, want %v", got, base.Add(10*time.Second))
		}
	case <-time.After(time.Second):
		t.Fatal("到期后未触发")
	}
}

func TestFake_AfterNonPositiveIsReady(t *testing.T) {
	f := clock.NewFake(time.Now())
	select {
	case <-f.After(0):
	default:
		t.Fatal("d <= 0 应立即就绪")
	}
}

func TestReal(t *testing.T) {
	c := clock.Real()
	before := c.Now()
	select {
	case got := <-c.After(time.Millisecond):
		if got.Before(before) {
			t.Errorf("After 返回的时间 %v 早于 %v", got, before)
		}
	case <-time.After(time.Second):
		t.Fatal("Real().After 未触发")
	}
}
