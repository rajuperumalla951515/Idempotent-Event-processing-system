package shared

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"unicode/utf8"
)

type PaymentEvent struct {
	EventID   string          `json:"event_id"`
	PaymentID string          `json:"payment_id"`
	Amount    int64           `json:"amount"`
	Currency  string          `json:"currency"`
	Status    string          `json:"status"`
	Metadata  json.RawMessage `json:"metadata,omitempty"`
}

type Envelope struct {
	Event       PaymentEvent `json:"event"`
	PayloadHash string       `json:"payload_hash"`
}

func CanonicalHash(event PaymentEvent) (string, error) {
	data, err := CanonicalJSON(event)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func CanonicalJSON(event PaymentEvent) ([]byte, error) {
	if event.EventID == "" || event.PaymentID == "" || event.Amount <= 0 ||
		event.Currency == "" || event.Status == "" {
		return nil, errors.New("event_id, payment_id, positive amount, currency, and status are required")
	}
	if utf8.RuneCountInString(event.EventID) > 255 ||
		utf8.RuneCountInString(event.PaymentID) > 255 ||
		utf8.RuneCountInString(event.Currency) > 10 ||
		utf8.RuneCountInString(event.Status) > 32 {
		return nil, errors.New("event_id, payment_id, currency, or status exceeds its maximum length")
	}
	canonical := map[string]string{
		"amount":     strconv.FormatInt(event.Amount, 10),
		"currency":   event.Currency,
		"event_id":   event.EventID,
		"payment_id": event.PaymentID,
		"status":     event.Status,
	}
	data, err := json.Marshal(canonical)
	if err != nil {
		return nil, fmt.Errorf("marshal canonical payment fields: %w", err)
	}
	return data, nil
}

func VerifyHMAC(secret string, body []byte, signature string) bool {
	if secret == "" || signature == "" {
		return false
	}
	expected := hmac.New(sha256.New, []byte(secret))
	_, _ = expected.Write(body)
	provided, err := hex.DecodeString(signature)
	if err != nil {
		return false
	}
	return hmac.Equal(expected.Sum(nil), provided)
}

func SignHMAC(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}
