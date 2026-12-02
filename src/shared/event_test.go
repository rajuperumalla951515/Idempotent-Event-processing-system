package shared

import (
	"encoding/json"
	"testing"
)

func TestCanonicalHashIgnoresMetadata(t *testing.T) {
	first := PaymentEvent{
		EventID: "evt-1", PaymentID: "pay-1", Amount: 2500, Currency: "INR",
		Status: "captured", Metadata: json.RawMessage(`{"source":"one"}`),
	}
	second := first
	second.Metadata = json.RawMessage(`{"source":"two","attempt":3}`)
	hash1, err := CanonicalHash(first)
	if err != nil {
		t.Fatal(err)
	}
	hash2, err := CanonicalHash(second)
	if err != nil {
		t.Fatal(err)
	}
	if hash1 != hash2 {
		t.Fatalf("metadata changed canonical hash: %s != %s", hash1, hash2)
	}

	second.Amount++
	hash3, err := CanonicalHash(second)
	if err != nil {
		t.Fatal(err)
	}
	if hash1 == hash3 {
		t.Fatal("changing amount did not change canonical hash")
	}
}

func TestHMACVerification(t *testing.T) {
	body := []byte(`{"event_id":"evt-1"}`)
	signature := SignHMAC("test-secret", body)
	if !VerifyHMAC("test-secret", body, signature) {
		t.Fatal("valid signature was rejected")
	}
	if VerifyHMAC("test-secret", body, signature+"00") {
		t.Fatal("invalid signature was accepted")
	}
	if VerifyHMAC("", body, signature) {
		t.Fatal("empty secret was accepted")
	}
}
