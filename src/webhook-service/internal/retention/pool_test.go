package retention

import "testing"

func Test_Cleanup_Pool_Uses_One_Connection_Whatever_The_Connection_String_Asks(t *testing.T) {
	cfg, err := poolConfig("postgres://u:p@localhost/db?pool_max_conns=32&pool_min_conns=8&pool_min_idle_conns=8")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MaxConns != 1 || cfg.MinConns != 0 || cfg.MinIdleConns != 0 {
		t.Fatalf("max=%d min=%d idle=%d", cfg.MaxConns, cfg.MinConns, cfg.MinIdleConns)
	}
}

func Test_Invalid_Cleanup_Connection_String_Is_Rejected(t *testing.T) {
	if _, err := poolConfig("postgres://u:p@localhost:notaport/db"); err == nil {
		t.Fatal("invalid connection string was accepted")
	}
}
