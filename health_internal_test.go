package ignite

import (
	"sync"
	"testing"
)

func TestHealth_AdvanceMonotonic(t *testing.T) {
	h := NewHealth()
	if h.State() != StateStarting {
		t.Fatalf("初始状态 = %v", h.State())
	}
	h.setDraining()
	h.setRunning() // 后到的 setRunning 不允许把 Draining 回退成 Running
	if h.State() != StateDraining {
		t.Fatalf("Draining 后 setRunning 不应回退状态，得到 %v", h.State())
	}

	// 并发交错 smoke（-race 下验证无数据竞争且状态不回退）
	for i := 0; i < 50; i++ {
		h := NewHealth()
		var wg sync.WaitGroup
		for j := 0; j < 8; j++ {
			wg.Add(2)
			go func() { defer wg.Done(); h.setRunning() }()
			go func() { defer wg.Done(); h.setDraining() }()
		}
		wg.Wait()
		h.setRunning()
		if h.State() != StateDraining {
			t.Fatalf("并发推进后终态应为 Draining，得到 %v", h.State())
		}
	}
}
