package ezstat

// 0.4.1 flush jitter: each timed flush waits the flush interval in use
// (10 s by default, 1 s with Fast, Options.FlushInterval when set) times
// U(1-j, 1+j), j = Options.FlushJitter (default 0.2), drawn again for every
// flush; 0 turns it off; size-triggered flushes never wait. The draw's source
// is injectable (FlushWait's r, or the batcher's flushRand). Offline:
// 127.0.0.1 only.

import (
	"fmt"
	"math"
	mrand "math/rand"
	"testing"
	"time"
)

func jitterOpt(v float64) *float64 { return &v }

// jitterSeq plays the given values in turn, then repeats the last one.
func jitterSeq(values ...float64) func() float64 {
	i := 0
	return func() float64 {
		v := values[len(values)-1]
		if i < len(values) {
			v = values[i]
		}
		i++
		return v
	}
}

func TestFlushJitterVersionAndDefaults(t *testing.T) {
	if Version != "0.4.2" || userAgent != "ezstat-go/0.4.2" {
		t.Fatalf("version %q, user agent %q", Version, userAgent)
	}
	if DefaultFlushJitter != 0.2 || MaxFlushJitter != 0.5 {
		t.Fatal("flush jitter constants changed")
	}
	if j := NewClient(testKey).batch.flushJitter; j != 0.2 {
		t.Fatalf("default jitter %v", j)
	}
	if j := NewClientWithOptions(testKey, Options{}).batch.flushJitter; j != 0.2 {
		t.Fatalf("zero Options jitter %v", j)
	}
	if j := NewClientWithOptions(testKey, Options{FlushJitter: jitterOpt(0)}).batch.flushJitter; j != 0 {
		t.Fatalf("jitter 0 gave %v", j)
	}
	if j := NewClientWithOptions(testKey, Options{FlushJitter: jitterOpt(0.1)}).batch.flushJitter; j != 0.1 {
		t.Fatalf("jitter 0.1 gave %v", j)
	}
}

func TestFlushJitterClamped(t *testing.T) {
	cases := map[float64]float64{0.9: 0.5, 0.5: 0.5, -1: 0, 0: 0, 0.35: 0.35}
	for in, want := range cases {
		if got := clampFlushJitter(in); got != want {
			t.Fatalf("clamp(%v) = %v, want %v", in, got, want)
		}
	}
	for _, bad := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if got := clampFlushJitter(bad); got != DefaultFlushJitter {
			t.Fatalf("clamp(%v) = %v, want the default", bad, got)
		}
	}
	if j := NewClientWithOptions(testKey, Options{FlushJitter: jitterOpt(2)}).batch.flushJitter; j != 0.5 {
		t.Fatalf("jitter 2 gave %v", j)
	}
	if j := NewClientWithOptions(testKey, Options{FlushJitter: jitterOpt(-0.3)}).batch.flushJitter; j != 0 {
		t.Fatalf("jitter -0.3 gave %v", j)
	}
}

func TestFlushWaitRange(t *testing.T) {
	iv := 10 * time.Second
	near := func(got, want time.Duration) bool {
		d := got - want
		return d > -time.Microsecond && d < time.Microsecond
	}
	if w := FlushWait(iv, 0.2, 0); !near(w, 8*time.Second) {
		t.Fatalf("r=0: %s", w)
	}
	if w := FlushWait(iv, 0.2, 0.5); !near(w, iv) {
		t.Fatalf("r=0.5: %s", w)
	}
	if w := FlushWait(iv, 0.2, 1-1.0/(1<<53)); w > 12*time.Second || w < 12*time.Second-time.Millisecond {
		t.Fatalf("r~1: %s", w)
	}
	// A source that strays outside [0, 1) cannot push the wait outside the band.
	if w := FlushWait(iv, 0.2, -5); !near(w, 8*time.Second) {
		t.Fatalf("r=-5: %s", w)
	}
	if w := FlushWait(iv, 0.2, 7); !near(w, 12*time.Second) {
		t.Fatalf("r=7: %s", w)
	}
	if w := FlushWait(iv, 0.2, math.NaN()); !near(w, iv) {
		t.Fatalf("r=NaN: %s", w)
	}
	// The clamp applies here too: 0.9 acts as 0.5.
	if w := FlushWait(iv, 0.9, 0); !near(w, 5*time.Second) {
		t.Fatalf("jitter 0.9, r=0: %s", w)
	}
	rng := mrand.New(mrand.NewSource(41))
	lo, hi := time.Duration(math.MaxInt64), time.Duration(0)
	for i := 0; i < 20000; i++ {
		w := FlushWait(flushInterval, DefaultFlushJitter, rng.Float64())
		if w < lo {
			lo = w
		}
		if w > hi {
			hi = w
		}
	}
	if lo < 8*time.Second || hi > 12*time.Second {
		t.Fatalf("waits %s..%s outside 8..12 s", lo, hi)
	}
	if lo > 8010*time.Millisecond || hi < 11990*time.Millisecond {
		t.Fatalf("waits %s..%s do not use the band", lo, hi)
	}
}

func TestFlushWaitMeanNearInterval(t *testing.T) {
	for _, seed := range []int64{7, time.Now().UnixNano()} {
		rng := mrand.New(mrand.NewSource(seed))
		const n = 20000
		var sum float64
		for i := 0; i < n; i++ {
			sum += float64(FlushWait(10*time.Second, 0.2, rng.Float64()))
		}
		mean := time.Duration(sum / n)
		// sd of U(8 s, 12 s) is 1.155 s; the sd of a 20,000-draw mean is 8.2 ms.
		if d := mean - 10*time.Second; d < -100*time.Millisecond || d > 100*time.Millisecond {
			t.Fatalf("seed %d: mean %s", seed, mean)
		}
	}
}

func TestFlushJitterZeroDisables(t *testing.T) {
	for _, r := range []float64{0, 0.25, 0.5, 0.999} {
		if w := FlushWait(10*time.Second, 0, r); w != 10*time.Second {
			t.Fatalf("jitter 0, r=%v: %s", r, w)
		}
	}
	c := NewClientWithOptions(testKey, Options{FlushJitter: jitterOpt(0)})
	defer c.Close()
	c.batch.mu.Lock()
	c.batch.flushRand = func() float64 { return 0 } // 8 s with jitter on
	w := c.batch.flushWaitLocked()
	c.batch.mu.Unlock()
	if w != flushInterval {
		t.Fatalf("jitter 0 drew %s", w)
	}
}

func TestFlushJitterDrawnEveryFlush(t *testing.T) {
	s := newStub(t)
	c := client04(s, Options{})
	defer c.Close()
	draws := 0
	src := jitterSeq(0, 0.5, 0.75, 0.25)
	c.batch.mu.Lock()
	c.batch.flushRand = func() float64 { draws++; return src() }
	c.batch.mu.Unlock()
	var waits []time.Duration
	for i := 0; i < 4; i++ {
		if err := c.Count(fmt.Sprintf("d%d", i), 1); err != nil {
			t.Fatal(err)
		}
		c.batch.mu.Lock()
		w := c.batch.flushWaitLocked()
		again := c.batch.flushWaitLocked()
		c.batch.mu.Unlock()
		if w != again {
			t.Fatalf("flush %d: the wait changed before the batch was taken: %s, %s", i, w, again)
		}
		waits = append(waits, w.Round(time.Millisecond))
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	want := []time.Duration{8 * time.Second, 10 * time.Second, 11 * time.Second, 9 * time.Second}
	if fmt.Sprint(waits) != fmt.Sprint(want) {
		t.Fatalf("waits %v, want %v", waits, want)
	}
	c.batch.mu.Lock()
	n := draws
	c.batch.mu.Unlock()
	if n != 4 {
		t.Fatalf("%d draws for 4 flushes", n)
	}
	if s.wait(4, 2*time.Second) != 4 {
		t.Fatalf("requests %d", s.n())
	}
}

func TestFlushJitterClientsDiffer(t *testing.T) {
	seen := map[time.Duration]bool{}
	for i := 0; i < 50; i++ {
		c := NewClient(testKey)
		c.batch.mu.Lock()
		w := c.batch.flushWaitLocked()
		c.batch.mu.Unlock()
		if w < 8*time.Second || w > 12*time.Second {
			t.Fatalf("wait %s", w)
		}
		seen[w] = true
		c.Close()
	}
	if len(seen) <= 40 {
		t.Fatalf("only %d distinct waits of 50", len(seen))
	}
}

func TestTimedFlushFollowsDrawnWait(t *testing.T) {
	s := newStub(t)
	early := client04(s, Options{})
	early.batch.flushRand = func() float64 { return 0 } // 8 s
	t0 := time.Now()
	_ = early.Count("early", 1)
	if s.wait(1, 14*time.Second) != 1 {
		t.Fatal("no batch")
	}
	if d := s.get(0).at.Sub(t0); d < 7750*time.Millisecond || d >= 9750*time.Millisecond {
		t.Fatalf("low draw flushed after %s", d)
	}
	early.Close()

	late := client04(s, Options{})
	late.batch.flushRand = func() float64 { return 0.99 } // 11.96 s
	t1 := time.Now()
	_ = late.Count("late", 1)
	time.Sleep(10500 * time.Millisecond)
	if s.n() != 1 {
		t.Fatal("a high draw flushed before 10.5 s")
	}
	if s.wait(2, 14*time.Second) != 2 {
		t.Fatal("no second batch")
	}
	if d := s.get(1).at.Sub(t1); d < 11700*time.Millisecond || d >= 13300*time.Millisecond {
		t.Fatalf("high draw flushed after %s", d)
	}
	late.Close()
}

func TestSizeFlushUnchangedWithJitter(t *testing.T) {
	s := newStub(t)
	c := client04(s, Options{FlushJitter: jitterOpt(0.5)})
	defer c.Close()
	c.batch.mu.Lock()
	c.batch.maxBatchBytes = 1 << 20 // the 64 KiB cap would fire first otherwise
	c.batch.mu.Unlock()
	c.batch.flushRand = func() float64 { return 0.999 } // a ~15 s timed wait
	t0 := time.Now()
	for i := 0; i < maxBatchPoints; i++ {
		if err := c.Count(fmt.Sprintf("s%d", i), 1); err != nil {
			t.Fatal(err)
		}
	}
	if s.wait(1, 2*time.Second) != 1 {
		t.Fatal("no batch at 1000 points")
	}
	if d := s.get(0).at.Sub(t0); d > time.Second {
		t.Fatalf("a full batch waited %s", d)
	}
	if n := len(s.body(0).Data); n != maxBatchPoints {
		t.Fatalf("%d points", n)
	}
}
