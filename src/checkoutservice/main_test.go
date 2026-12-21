// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/GoogleCloudPlatform/microservices-demo/src/checkoutservice/genproto"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// rpcHook lets a test observe or stall one fake RPC; nil succeeds at once.
type rpcHook func(ctx context.Context) error

func (h rpcHook) run(ctx context.Context) error {
	if h == nil {
		return nil
	}
	return h(ctx)
}

// hang stands in for an unresponsive dependency: it returns only once the
// caller's deadline or cancellation reaches the server.
func hang(ctx context.Context) error {
	<-ctx.Done()
	return status.FromContextError(ctx.Err()).Err()
}

type fakeCart struct {
	pb.UnimplementedCartServiceServer
}

func (fakeCart) GetCart(context.Context, *pb.GetCartRequest) (*pb.Cart, error) {
	return &pb.Cart{Items: []*pb.CartItem{{ProductId: "OLJCESPC7Z", Quantity: 2}}}, nil
}

func (fakeCart) EmptyCart(context.Context, *pb.EmptyCartRequest) (*pb.Empty, error) {
	return &pb.Empty{}, nil
}

type fakeCatalog struct {
	pb.UnimplementedProductCatalogServiceServer
}

func (fakeCatalog) GetProduct(_ context.Context, req *pb.GetProductRequest) (*pb.Product, error) {
	return &pb.Product{Id: req.GetId(), PriceUsd: &pb.Money{CurrencyCode: "USD", Units: 10}}, nil
}

type fakeCurrency struct {
	pb.UnimplementedCurrencyServiceServer
}

func (fakeCurrency) Convert(_ context.Context, req *pb.CurrencyConversionRequest) (*pb.Money, error) {
	return &pb.Money{CurrencyCode: req.GetToCode(), Units: req.GetFrom().GetUnits(), Nanos: req.GetFrom().GetNanos()}, nil
}

type fakeShipping struct {
	pb.UnimplementedShippingServiceServer
	getQuote, shipOrder rpcHook
	shipOrderCalls      atomic.Int32
}

func (f *fakeShipping) GetQuote(ctx context.Context, _ *pb.GetQuoteRequest) (*pb.GetQuoteResponse, error) {
	if err := f.getQuote.run(ctx); err != nil {
		return nil, err
	}
	return &pb.GetQuoteResponse{CostUsd: &pb.Money{CurrencyCode: "USD", Units: 5}}, nil
}

func (f *fakeShipping) ShipOrder(ctx context.Context, _ *pb.ShipOrderRequest) (*pb.ShipOrderResponse, error) {
	f.shipOrderCalls.Add(1)
	if err := f.shipOrder.run(ctx); err != nil {
		return nil, err
	}
	return &pb.ShipOrderResponse{TrackingId: "TRACK-1"}, nil
}

type fakePayment struct {
	pb.UnimplementedPaymentServiceServer
	charge rpcHook
	calls  atomic.Int32
}

func (f *fakePayment) Charge(ctx context.Context, _ *pb.ChargeRequest) (*pb.ChargeResponse, error) {
	f.calls.Add(1)
	if err := f.charge.run(ctx); err != nil {
		return nil, err
	}
	return &pb.ChargeResponse{TransactionId: "TX-1"}, nil
}

type fakeEmail struct {
	pb.UnimplementedEmailServiceServer
	send  rpcHook
	calls atomic.Int32
}

func (f *fakeEmail) SendOrderConfirmation(ctx context.Context, _ *pb.SendOrderConfirmationRequest) (*pb.Empty, error) {
	f.calls.Add(1)
	if err := f.send.run(ctx); err != nil {
		return nil, err
	}
	return &pb.Empty{}, nil
}

// backends holds the fakes a test can stall or observe. Set hooks before
// calling newTestCheckout.
type backends struct {
	shipping fakeShipping
	payment  fakePayment
	email    fakeEmail
}

// newTestCheckout returns a checkoutService with production defaults, wired over
// in-memory gRPC to b and to always-succeeding cart, catalog and currency
// fakes. Its client connection is instrumented as in production, with tracing
// from the returned TracerProvider.
func newTestCheckout(t *testing.T, b *backends) (*checkoutService, *sdktrace.TracerProvider) {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	pb.RegisterCartServiceServer(srv, fakeCart{})
	pb.RegisterProductCatalogServiceServer(srv, fakeCatalog{})
	pb.RegisterCurrencyServiceServer(srv, fakeCurrency{})
	pb.RegisterShippingServiceServer(srv, &b.shipping)
	pb.RegisterPaymentServiceServer(srv, &b.payment)
	pb.RegisterEmailServiceServer(srv, &b.email)
	go func() { _ = srv.Serve(lis) }()

	tp := sdktrace.NewTracerProvider()
	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler(
			otelgrpc.WithTracerProvider(tp),
			otelgrpc.WithPropagators(propagation.TraceContext{}))))
	if err != nil {
		t.Fatalf("grpc.NewClient() error = %v", err)
	}

	cs := newCheckoutService()
	cs.cartSvcConn, cs.productCatalogSvcConn, cs.currencySvcConn = conn, conn, conn
	cs.shippingSvcConn, cs.paymentSvcConn, cs.emailSvcConn = conn, conn, conn

	// Cleanups run last first: background e-mails finish before teardown.
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	t.Cleanup(srv.Stop)
	t.Cleanup(func() { _ = conn.Close() })
	t.Cleanup(func() { cs.emails.wait() })
	return cs, tp
}

func testOrderRequest() *pb.PlaceOrderRequest {
	return &pb.PlaceOrderRequest{
		UserId:       "user-1",
		UserCurrency: "USD",
		Email:        "someone@example.com",
		Address: &pb.Address{
			StreetAddress: "1600 Amphitheatre Parkway",
			City:          "Mountain View",
			State:         "CA",
			Country:       "US",
			ZipCode:       94043,
		},
		CreditCard: &pb.CreditCardInfo{
			CreditCardNumber:          "4432-8015-6152-0454",
			CreditCardExpirationMonth: 1,
			CreditCardExpirationYear:  2039,
			CreditCardCvv:             672,
		},
	}
}

// traceparent returns the W3C traceparent header ctx would propagate.
func traceparent(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return carrier.Get("traceparent")
}

// TestPlaceOrderSendsPerCallDeadlines checks that the payment, shipping and
// e-mail RPCs reach their servers with the production deadlines, although the
// caller - like the frontend - sets none.
func TestPlaceOrderSendsPerCallDeadlines(t *testing.T) {
	type seen struct {
		remaining time.Duration
		ok        bool
	}
	var (
		mu       sync.Mutex
		deadline = map[string]seen{}
	)
	record := func(rpc string) rpcHook {
		return func(ctx context.Context) error {
			d, ok := ctx.Deadline()
			mu.Lock()
			defer mu.Unlock()
			deadline[rpc] = seen{remaining: time.Until(d), ok: ok}
			return nil
		}
	}
	b := &backends{}
	b.shipping.getQuote = record("GetQuote")
	b.shipping.shipOrder = record("ShipOrder")
	b.payment.charge = record("Charge")
	b.email.send = record("SendOrderConfirmation")
	cs, _ := newTestCheckout(t, b)

	if _, err := cs.PlaceOrder(context.Background(), testOrderRequest()); err != nil {
		t.Fatalf("PlaceOrder() error = %v", err)
	}
	cs.emails.wait()

	mu.Lock()
	defer mu.Unlock()
	for rpc, limit := range map[string]time.Duration{
		"GetQuote":              shippingTimeout,
		"ShipOrder":             shippingTimeout,
		"Charge":                paymentTimeout,
		"SendOrderConfirmation": emailTimeout,
	} {
		got, called := deadline[rpc]
		switch {
		case !called:
			t.Errorf("%s was not called", rpc)
		case !got.ok:
			t.Errorf("%s reached the server without a deadline", rpc)
		case got.remaining <= 0 || got.remaining > limit:
			t.Errorf("%s reached the server with %v left, want within (0, %v]", rpc, got.remaining, limit)
		}
	}
}

// TestPlaceOrderFailsFastWhenCriticalDependencyHangs checks that a hung payment
// or shipping service fails the order at its deadline instead of holding it
// open, that each call is made once (no retries), and that no later step runs.
func TestPlaceOrderFailsFastWhenCriticalDependencyHangs(t *testing.T) {
	const callTimeout = 50 * time.Millisecond
	tests := []struct {
		name          string
		stall         func(*backends)
		wantCode      codes.Code
		wantCharges   int32
		wantShipments int32
	}{
		{
			name:     "shipping quote",
			stall:    func(b *backends) { b.shipping.getQuote = hang },
			wantCode: codes.Internal,
		},
		{
			name:        "payment",
			stall:       func(b *backends) { b.payment.charge = hang },
			wantCode:    codes.Internal,
			wantCharges: 1,
		},
		{
			name:          "ship order",
			stall:         func(b *backends) { b.shipping.shipOrder = hang },
			wantCode:      codes.Unavailable,
			wantCharges:   1,
			wantShipments: 1,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := &backends{}
			tc.stall(b)
			cs, _ := newTestCheckout(t, b)
			cs.timeouts.payment = callTimeout
			cs.timeouts.shipping = callTimeout

			// The outer deadline only stops a regression from hanging the test;
			// a correct PlaceOrder returns long before it.
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			start := time.Now()
			_, err := cs.PlaceOrder(ctx, testOrderRequest())
			elapsed := time.Since(start)

			if got := status.Code(err); got != tc.wantCode {
				t.Errorf("PlaceOrder() code = %v (err %v), want %v", got, err, tc.wantCode)
			}
			if elapsed < callTimeout || elapsed > 2*time.Second {
				t.Errorf("PlaceOrder() took %v, want about the %v call timeout", elapsed, callTimeout)
			}
			cs.emails.wait()
			if got := b.payment.calls.Load(); got != tc.wantCharges {
				t.Errorf("Charge calls = %d, want %d", got, tc.wantCharges)
			}
			if got := b.shipping.shipOrderCalls.Load(); got != tc.wantShipments {
				t.Errorf("ShipOrder calls = %d, want %d", got, tc.wantShipments)
			}
			if got := b.email.calls.Load(); got != 0 {
				t.Errorf("SendOrderConfirmation calls = %d for a failed order, want 0", got)
			}
		})
	}
}

// TestPlaceOrderDoesNotWaitForEmail checks that an order completes while its
// confirmation e-mail is still in flight, and that the e-mail - still running
// after PlaceOrder has returned and its context has been cancelled, as gRPC
// does - reaches emailservice in the order's trace.
func TestPlaceOrderDoesNotWaitForEmail(t *testing.T) {
	type received struct {
		traceparent string
		ctxErr      error
	}
	got := make(chan received, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseEmail := func() { releaseOnce.Do(func() { close(release) }) }

	b := &backends{}
	b.email.send = func(ctx context.Context) error {
		select {
		case <-release:
		case <-ctx.Done():
		}
		md, _ := metadata.FromIncomingContext(ctx)
		got <- received{traceparent: strings.Join(md.Get("traceparent"), ","), ctxErr: ctx.Err()}
		return nil
	}
	cs, tp := newTestCheckout(t, b)
	t.Cleanup(releaseEmail) // runs before the e-mail wait, even if the test fails
	// Long enough that only a PlaceOrder that does not wait can return promptly.
	cs.timeouts.email = time.Minute

	ctx, cancel := context.WithCancel(context.Background())
	ctx, span := tp.Tracer("test").Start(ctx, "frontend /cart/checkout")
	done := make(chan error, 1)
	go func() {
		_, err := cs.PlaceOrder(ctx, testOrderRequest())
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("PlaceOrder() error = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("PlaceOrder is waiting for the confirmation e-mail")
	}

	cancel()
	span.End()
	releaseEmail()
	cs.emails.wait()

	select {
	case r := <-got:
		if r.ctxErr != nil {
			t.Errorf("emailservice saw %v: the e-mail must outlive the PlaceOrder request", r.ctxErr)
		}
		if want := span.SpanContext().TraceID().String(); !strings.Contains(r.traceparent, want) {
			t.Errorf("e-mail traceparent = %q, want it in trace %s", r.traceparent, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the confirmation e-mail never reached emailservice")
	}
}

// TestPlaceOrderDropsEmailWhenSendSlotsAreFull checks that with every e-mail
// slot busy a further order still completes, and its e-mail is dropped rather
// than queued.
func TestPlaceOrderDropsEmailWhenSendSlotsAreFull(t *testing.T) {
	release := make(chan struct{})
	b := &backends{}
	b.email.send = func(ctx context.Context) error {
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil
	}
	cs, _ := newTestCheckout(t, b)
	cs.emails = newEmailSender(1)

	for i := 1; i <= 2; i++ {
		if _, err := cs.PlaceOrder(context.Background(), testOrderRequest()); err != nil {
			t.Fatalf("PlaceOrder() #%d error = %v", i, err)
		}
	}
	close(release)
	cs.emails.wait()

	if got := b.email.calls.Load(); got != 1 {
		t.Errorf("emailservice got %d confirmations, want 1: the second order's must be dropped", got)
	}
}

func TestEmailSenderIsBounded(t *testing.T) {
	s := newEmailSender(2)
	release := make(chan struct{})
	block := func(context.Context) { <-release }

	for i := 1; i <= 2; i++ {
		if !s.tryGo(context.Background(), block) {
			t.Fatalf("tryGo() #%d = false with a free slot", i)
		}
	}
	if s.tryGo(context.Background(), block) {
		t.Error("tryGo() = true with every slot busy")
	}
	close(release)
	s.wait()

	if !s.tryGo(context.Background(), func(context.Context) {}) {
		t.Error("tryGo() = false after the slots were freed")
	}
	s.wait()
}

func TestEmailSenderKeepsTraceButNotCancellation(t *testing.T) {
	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	ctx, cancel := context.WithCancel(context.Background())
	ctx, span := tp.Tracer("test").Start(ctx, "PlaceOrder")
	defer span.End()
	want := traceparent(ctx)

	proceed := make(chan struct{})
	var (
		ctxErr error
		got    string
	)
	s := newEmailSender(1)
	if !s.tryGo(ctx, func(ctx context.Context) {
		<-proceed
		ctxErr = ctx.Err()
		got = traceparent(ctx)
	}) {
		t.Fatal("tryGo() = false with a free slot")
	}
	cancel()
	close(proceed)
	s.wait()

	if ctxErr != nil {
		t.Errorf("send's context error = %v after the request was cancelled, want nil", ctxErr)
	}
	if want == "" || got != want {
		t.Errorf("send's traceparent = %q, want the request's %q", got, want)
	}
}
