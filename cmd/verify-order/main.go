package main

import (
	"context"
	"fmt"
	"os"

	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	databaseURL := os.Getenv("DATABASE_URL")
	paymentID := os.Getenv("VERIFY_PAYMENT_ID")
	if databaseURL == "" || paymentID == "" {
		fmt.Fprintln(os.Stderr, "DATABASE_URL and VERIFY_PAYMENT_ID are required")
		os.Exit(2)
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer pool.Close()
	var count int64
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM orders WHERE payment_id = $1", paymentID).Scan(&count); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if count != 1 {
		fmt.Fprintf(os.Stderr, "expected exactly one order for %q, found %d\n", paymentID, count)
		os.Exit(1)
	}
	fmt.Printf("verified exactly one order for payment %s\n", paymentID)
}
