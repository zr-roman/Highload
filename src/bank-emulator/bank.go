package main

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"
)

const (
	StatusApproved = "approved"
	StatusDeclined = "declined"
	StatusVoided   = "voided" // cancelled before the money was taken: after an approval, or before the authorization came
)

var (
	// ErrConflict: the payment id was already used for a payment with other details.
	ErrConflict = errors.New("payment id already used with different payment details")

	// ErrNotApproved: the payment was declined, so there is no authorization to void.
	ErrNotApproved = errors.New("payment was declined, there is nothing to void")
)

// AuthorizationRequest is what Payments.Api asks the bank.
type AuthorizationRequest struct {
	PaymentID  string `json:"paymentId"`
	MerchantID int64  `json:"merchantId"`
	Amount     int64  `json:"amount"`   // in minor units: kopecks
	Currency   string `json:"currency"` // ISO 4217, for example "RUB"
}

// Authorization is the bank's decision. The same payment id always gets the same decision;
// the only change it can see later is a void of an approved payment.
// A void that comes before the authorization is a decision too: the authorization that comes late gets it.
type Authorization struct {
	PaymentID         string     `json:"paymentId"`
	Status            string     `json:"status"`                      // StatusApproved, StatusDeclined or StatusVoided
	AuthorizationCode string     `json:"authorizationCode,omitempty"` // six digits, only for approved payments
	DecidedAt         time.Time  `json:"decidedAt"`
	VoidedAt          *time.Time `json:"voidedAt,omitempty"` // only for voided payments
}

// decision is what the bank remembers about a payment: the request, to detect conflicts, and the answer.
// The request is empty while the payment is only voided: its authorization has not come yet, and may never come.
type decision struct {
	request       AuthorizationRequest
	authorization Authorization
}

// decided reports whether the decision answers an authorization; a void of an unknown payment has none to answer yet.
func (d decision) decided() bool {
	return d.request.PaymentID != ""
}

// Bank decides on payments and remembers every decision. It is safe for concurrent use.
type Bank struct {
	cfg Config

	// random returns a number in [0, 1). Tests replace it to make outcomes predictable.
	random func() float64

	mu        sync.Mutex // guards decisions
	decisions map[string]decision
}

func NewBank(cfg Config) *Bank {
	return &Bank{
		cfg:       cfg,
		random:    rand.Float64,
		decisions: make(map[string]decision),
	}
}

// Authorize returns the earlier decision for this payment id, or decides now and remembers it.
// A repeated request with the same payment id but other details is a client error: ErrConflict.
func (b *Bank) Authorize(req AuthorizationRequest) (Authorization, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	d, ok := b.decisions[req.PaymentID]

	// Отмена пришла раньше авторизации: холд не ставится, платёж остаётся отменённым.
	if ok && !d.decided() {
		d.request = req // from now on a request with other details is a conflict, as for any payment
		b.decisions[req.PaymentID] = d
		return d.authorization, nil
	}

	// Платёж уже был: те же данные — сохранённый ответ, другие — конфликт.
	if ok {
		if req != d.request {
			return Authorization{}, ErrConflict
		}
		return d.authorization, nil
	}

	// Новый платёж: решить, запомнить, ответить.
	auth := Authorization{DecidedAt: time.Now().UTC(), Status: StatusApproved, PaymentID: req.PaymentID}
	if b.cfg.DeclineMerchants.Contains(req.MerchantID) || b.chance(b.cfg.DeclinePercent) {
		auth.Status = StatusDeclined
	} else {
		auth.AuthorizationCode = fmt.Sprintf("%06d", rand.IntN(1_000_000))
	}
	b.decisions[req.PaymentID] = decision{request: req, authorization: auth}

	return auth, nil
}

// Void cancels an approved authorization: the hold on the customer's money is released.
// Idempotent: voiding a voided payment returns the same authorization, with the same VoidedAt.
// The bank has no decision for the payment: the void is remembered, and an authorization that comes later is not
// approved (timeout reversal). ErrNotApproved if the payment was declined: that decision is final, so no later
// authorization of the same payment id can be approved either.
func (b *Bank) Void(paymentID string) (Authorization, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	d, ok := b.decisions[paymentID]
	now := time.Now().UTC()
	if !ok {
		auth := Authorization{PaymentID: paymentID, Status: StatusVoided, DecidedAt: now, VoidedAt: &now}
		b.decisions[paymentID] = decision{authorization: auth}
		return auth, nil
	}

	switch d.authorization.Status {
	case StatusVoided:
		return d.authorization, nil
	case StatusDeclined:
		return Authorization{}, ErrNotApproved
	}

	// Status = Approved: keep the code and the time of the decision, add the time of the void.
	d.authorization.VoidedAt = &now
	d.authorization.Status = StatusVoided
	b.decisions[paymentID] = d // the map holds copies: the changed one has to be stored back

	return d.authorization, nil
}

// Get returns the decision for a payment id, if the bank has made one.
func (b *Bank) Get(paymentID string) (Authorization, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	d, ok := b.decisions[paymentID]
	return d.authorization, ok
}

// MerchantOf returns the merchant of a payment the bank has seen an authorization of. The void handler needs it
// to fail the requests of BANK_ERROR_MERCHANT: a void carries only the payment id.
func (b *Bank) MerchantOf(paymentID string) (int64, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	d, ok := b.decisions[paymentID]
	return d.request.MerchantID, ok && d.decided()
}

// chance reports true with the given probability in percent: 0 never, 100 always.
func (b *Bank) chance(percent int) bool {
	return b.random()*100 < float64(percent)
}

// processingDelay is how long a normal authorization takes: the latency plus a random part of the jitter.
func (b *Bank) processingDelay() time.Duration {
	return b.cfg.Latency + time.Duration(b.random()*float64(b.cfg.Jitter))
}
