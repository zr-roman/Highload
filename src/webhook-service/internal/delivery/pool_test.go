package delivery

import (
	"context"
	"testing"
)

func Test_Pool_Limit_Depends_On_Workers(t *testing.T) {
	for _, tc := range []struct{ workers, configured, want int }{
		{1, 0, 1}, {4, 0, 4}, {8, 0, 8}, {128, 0, 16}, {128, 32, 32}, {8, 3, 3},
	} {
		cfg, err := poolConfig("postgres://localhost/webhooks", tc.workers, tc.configured)
		if err != nil || int(cfg.MaxConns) != tc.want {
			t.Fatalf("workers=%d configured=%d cfg=%v err=%v", tc.workers, tc.configured, cfg, err)
		}
	}
	for _, tc := range []struct{ workers, configured int }{{0, 1}, {129, 1}, {4, 5}, {4, -1}} {
		if _, err := poolConfig("postgres://localhost/webhooks", tc.workers, tc.configured); err == nil {
			t.Fatalf("accepted workers=%d pool=%d", tc.workers, tc.configured)
		}
	}
	if _, err := poolConfig("postgres://localhost/webhooks?pool_min_conns=5", 4, 4); err == nil {
		t.Fatal("pool minimum exceeds maximum")
	}
	cfg, err := poolConfig("postgres://localhost/webhooks?pool_max_conns=30", 8, 3)
	if err != nil || cfg.MaxConns != 3 {
		t.Fatalf("explicit service limit should win: %v %v", cfg, err)
	}
}

func Test_Runner_Creates_Pool_With_Expected_Limit(t *testing.T) {
	r := &Runner{DatabaseURL: "postgres://localhost/webhooks", Workers: 8, PoolMaxConns: 6}
	pool, err := r.databasePool(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if got := pool.Config().MaxConns; got != 6 {
		t.Fatalf("pool max=%d", got)
	}
}
