package clock

import (
	"sync"
	"testing"
	"time"
)

func Test_Fake_Clock_Stands_Still_Until_Advanced(t *testing.T) {
	start := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	c := NewFake(start)
	if !c.Now().Equal(start) || !c.Now().Equal(start) {
		t.Fatal("a fake clock must not move by itself")
	}
	c.Advance(90 * time.Minute)
	if want := start.Add(90 * time.Minute); !c.Now().Equal(want) {
		t.Fatalf("Now = %v, want %v", c.Now(), want)
	}
}

func Test_Fake_Clock_Keeps_UTC(t *testing.T) {
	zone := time.FixedZone("UTC+3", 3*60*60)
	c := NewFake(time.Date(2026, 12, 13, 13, 0, 0, 0, zone))
	if c.Now().Location() != time.UTC {
		t.Fatalf("location = %v, want UTC", c.Now().Location())
	}
}

func Test_Fake_Clock_Refuses_To_Go_Back(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("Advance with a negative duration must panic")
		}
	}()
	NewFake(time.Now()).Advance(-time.Second)
}

func Test_Fake_Clock_Is_Safe_For_Concurrent_Use(t *testing.T) {
	c := NewFake(time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC))
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(2)
		go func() { defer wg.Done(); c.Advance(time.Second) }()
		go func() { defer wg.Done(); _ = c.Now() }()
	}
	wg.Wait()
	if want := time.Date(2026, 12, 13, 10, 0, 50, 0, time.UTC); !c.Now().Equal(want) {
		t.Fatalf("Now = %v, want %v", c.Now(), want)
	}
}

func Test_System_Clock_Is_Close_To_The_Real_One_And_In_UTC(t *testing.T) {
	before := time.Now()
	got := System{}.Now()
	if got.Location() != time.UTC || got.Before(before.Add(-time.Second)) || got.After(time.Now().Add(time.Second)) {
		t.Fatalf("System.Now = %v, not the current time in UTC", got)
	}
}
