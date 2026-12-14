package api

import (
	"context"
	"crypto/subtle"
	_ "embed"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	semconv "go.opentelemetry.io/otel/semconv/v1.41.0"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/time/rate"

	"github.com/bsv-blockchain/merkle-service/internal/config"
	"github.com/bsv-blockchain/merkle-service/internal/datahub"
	"github.com/bsv-blockchain/merkle-service/internal/kafka"
	"github.com/bsv-blockchain/merkle-service/internal/latereg"
	"github.com/bsv-blockchain/merkle-service/internal/logfields"
	"github.com/bsv-blockchain/merkle-service/internal/metrics"
	"github.com/bsv-blockchain/merkle-service/internal/service"
	"github.com/bsv-blockchain/merkle-service/internal/store"
)

//go:embed dashboard.html
var dashboardHTML []byte

// Server implements the API server service.
type Server struct {
	service.BaseService

	cfg             config.APIConfig
	httpServer      *http.Server
	router          chi.Router
	regStore        store.RegistrationStore
	urlRegistry     store.CallbackURLRegistry
	dataHubRegistry store.DataHubRegistry
	dataHubClient   *datahub.Client
	blockProducer   reprocessBlockProducer
	// dedupStore, when non-nil, lets /reprocess clear stale callback-dedup
	// entries for the target (blockHash, callbackURL) so that
	// freshly-emitted STUMP and BLOCK_PROCESSED callbacks from a
	// reprocess aren't suppressed by entries left behind by a prior
	// delivery that exhausted its retry chain and went to DLQ
	// (bsv-blockchain/merkle-service#122).
	dedupStore store.CallbackDedupStore
	// backend is the configured store backend label ("aerospike"/"sql")
	// used to tag DB metrics emitted from handlers.
	backend string
	// fallbackDataHubURLs are operator-configured DataHubs probed by
	// /reprocess before the dynamically-discovered ones.
	fallbackDataHubURLs []string
	health              store.BackendHealth
	// allowPrivateCallbackIPs, when true, lets /watch accept callback
	// URLs that resolve to loopback/link-local/RFC1918 addresses.
	// Defaults to false (deny). See SetAllowPrivateCallbackIPs and
	// CallbackConfig.AllowPrivateIPs.
	allowPrivateCallbackIPs bool
	// reprocessLimiter token-bucket-throttles POST /reprocess. nil when
	// api.reprocessRateLimitRps <= 0 (rate limiting disabled). Built in Init.
	reprocessLimiter *rate.Limiter
	// reprocessSem caps concurrent in-flight POST /reprocess requests. nil when
	// api.maxInflightReprocess <= 0 (cap disabled). Built in Init.
	reprocessSem chan struct{}
	// callbackProducer publishes to the callback topic for late registration
	// recovery (a /watch whose txid is already mined is served from the
	// record's mined mark; see package latereg). nil disables the serving half;
	// the block path's stamping is governed by
	// BlockConfig.LateRegistrationRecovery.
	callbackProducer latereg.Publisher
	// lateExpectedStumps and lateCounter let latereg.Complete tell a block
	// that is still being processed from one that is done; see latereg.Deps.
	lateExpectedStumps store.ExpectedStumpStore
	lateCounter        store.SubtreeCounterStore
	// lateRegistrationEnabled mirrors BlockConfig.LateRegistrationRecovery for
	// the api-server, which only holds APIConfig.
	lateRegistrationEnabled bool
	// lateServeTimeout is the time a /watch has for all of its
	// late-registration steps together (see waitLate). Zero means
	// defaultLateServeTimeout.
	lateServeTimeout time.Duration
}

// defaultLateServeTimeout is one budget, counted from the start of the
// request, for every late-registration step of a /watch: the STUMP before
// the registration is stored (again if the mark changes meanwhile) and the
// hand-over after it. A broker that does not
// answer therefore cannot by itself hold a late /watch past the server's 10 s
// WriteTimeout. The registration's own store calls are not part of it (they
// keep their own timeouts); when they are slow, less of the budget is left
// for the hand-over, and a hand-over cut short is counted as publish_failed.
const defaultLateServeTimeout = 8 * time.Second

// LateRegistrationDeps wires late registration recovery into /watch. Pass
// nil, or a nil CallbackProducer, to leave /watch serving nothing for mined
// txids (the pre-recovery behavior).
type LateRegistrationDeps struct {
	CallbackProducer *kafka.Producer
	// ExpectedStumps and SubtreeCounter are the stores the subtree workers
	// use. Pass a nil ExpectedStumps when block.emitExpectedStumpSet is off.
	ExpectedStumps store.ExpectedStumpStore
	SubtreeCounter store.SubtreeCounterStore
	// Enabled should be BlockConfig.LateRegistrationRecoveryEnabled().
	Enabled bool
}

// SetLateRegistrationDeps wires the callback producer, stores and switch for
// late registration recovery. Safe to call before or after Init.
func (s *Server) SetLateRegistrationDeps(deps *LateRegistrationDeps) {
	if deps == nil {
		return
	}
	if deps.CallbackProducer != nil {
		s.callbackProducer = deps.CallbackProducer
	}
	s.lateExpectedStumps = deps.ExpectedStumps
	s.lateCounter = deps.SubtreeCounter
	s.lateRegistrationEnabled = deps.Enabled
}

// SetUpLateRegistration wires late registration recovery into /watch from
// cfg, for the binaries that serve the API. With
// block.lateRegistrationRecovery off it does nothing: no callback producer is
// created, so the callback topic is not a startup dependency. The returned
// func closes what it created; it is nil only with an error.
func (s *Server) SetUpLateRegistration(cfg *config.Config, reg *store.Registry, logger *slog.Logger) (func(), error) {
	if !cfg.Block.LateRegistrationRecoveryEnabled() {
		return func() {}, nil
	}
	producer, err := kafka.NewProducer(cfg.Kafka.Brokers, cfg.Kafka.CallbackTopic, cfg.Kafka.TopicPartitions(), cfg.Kafka.TopicRetention(), logger)
	if err != nil {
		return nil, fmt.Errorf("creating the callback producer for late registration recovery: %w", err)
	}
	// The expected-STUMP set is recorded and attached only while
	// block.emitExpectedStumpSet is on; late registrations follow that switch.
	var expected store.ExpectedStumpStore
	if cfg.Block.EmitExpectedStumpSetEnabled() {
		expected = reg.ExpectedStump
	}
	s.SetLateRegistrationDeps(&LateRegistrationDeps{
		CallbackProducer: producer,
		ExpectedStumps:   expected,
		SubtreeCounter:   reg.SubtreeCounter,
		Enabled:          true,
	})
	return func() { _ = producer.Close() }, nil
}

// reprocessBlockProducer is the minimal kafka.Producer surface the /reprocess
// handler needs. Defined as an interface so unit tests can substitute a
// no-network producer without touching Sarama.
type reprocessBlockProducer interface {
	PublishWithHashKey(ctx context.Context, key string, value []byte) error
}

// ReprocessDeps bundles the dependencies the /reprocess endpoint needs that
// /watch does not. Bundled in their own struct so existing callers of
// NewServer keep their signature; pass nil to disable /reprocess.
type ReprocessDeps struct {
	DataHubRegistry     store.DataHubRegistry
	DataHubClient       *datahub.Client
	BlockProducer       *kafka.Producer
	FallbackDataHubURLs []string
	// DedupStore wires the callback-dedup store so /reprocess can clear
	// stale dedup entries for the (blockHash, callbackURL) pair before
	// publishing. Optional — when nil, /reprocess proceeds without
	// clearing (legacy behavior).
	DedupStore store.CallbackDedupStore
}

func NewServer(cfg config.APIConfig, regStore store.RegistrationStore, urlRegistry store.CallbackURLRegistry, health store.BackendHealth, logger *slog.Logger) *Server {
	s := &Server{
		cfg:         cfg,
		regStore:    regStore,
		urlRegistry: urlRegistry,
		health:      health,
	}
	s.InitBase("api-server")
	if logger != nil {
		s.Logger = logger
	}
	return s
}

// SetReprocessDeps wires the dependencies needed for the /reprocess endpoint.
// Must be called before Init for the route to be registered. Passing nil or
// any-nil leaves /reprocess disabled (the route returns 503 at request time).
func (s *Server) SetReprocessDeps(deps *ReprocessDeps) {
	if deps == nil {
		return
	}
	s.dataHubRegistry = deps.DataHubRegistry
	s.dataHubClient = deps.DataHubClient
	if deps.BlockProducer != nil {
		s.blockProducer = deps.BlockProducer
	}
	s.fallbackDataHubURLs = deps.FallbackDataHubURLs
	s.dedupStore = deps.DedupStore
}

// SetBackend records the store-backend label for DB metrics emitted from
// API handlers ("aerospike" or "sql").
func (s *Server) SetBackend(backend string) {
	if backend == config.BackendSQL {
		s.backend = metrics.BackendSQL
	} else {
		s.backend = metrics.BackendAerospike
	}
}

// backendLabel returns the configured store-backend label. Defaults to
// aerospike when SetBackend hasn't been called.
func (s *Server) backendLabel() string {
	if s.backend == "" {
		return metrics.BackendAerospike
	}
	return s.backend
}

// SetAllowPrivateCallbackIPs toggles the SSRF guard on /watch. When false
// (the default) callback URLs resolving to private/loopback/link-local
// destinations are rejected at registration time. Wire this from
// CallbackConfig.AllowPrivateIPs at startup.
func (s *Server) SetAllowPrivateCallbackIPs(allow bool) {
	s.allowPrivateCallbackIPs = allow
	if allow && s.Logger != nil {
		s.Logger.Warn(
			"SSRF guard relaxed: /watch will accept callback URLs pointing at private/loopback/link-local addresses",
			"setting", "callback.allowPrivateIPs",
		)
	}
}

// Router returns the chi router. Must be called after Init.
func (s *Server) Router() chi.Router {
	return s.router
}

func (s *Server) Init(cfg interface{}) error {
	s.router = chi.NewRouter()

	// Middleware. tracingRouteMiddleware runs outermost (before RequestID) so
	// it observes the fully-routed request before naming the span — it relies
	// on the span otelhttp.NewHandler starts at the http.Server.Handler layer
	// below already being present in the request context.
	s.router.Use(tracingRouteMiddleware)
	s.router.Use(middleware.RequestID)
	s.router.Use(middlewareLogger(s.Logger))
	s.router.Use(metrics.ChiMiddleware)
	s.router.Use(middleware.Recoverer)

	// Build the /reprocess rate limiter and in-flight cap from config before
	// registering routes (the per-route middleware close over these).
	s.initReprocessGuards()
	// Fail-open notice: with no token configured, /reprocess is unauthenticated.
	if s.cfg.AuthToken == "" && s.Logger != nil {
		s.Logger.Warn(
			"inbound API auth disabled: POST /reprocess is served unauthenticated; set api.authToken (env API_AUTH_TOKEN) to enforce",
			"setting", "api.authToken",
		)
	}

	// Routes
	s.router.Get("/", handleDashboard)
	// /watch is unauthenticated by default (low abuse ceiling); operators can
	// opt in via api.requireWatchAuth once every client provisions a token.
	if s.cfg.RequireWatchAuth {
		s.router.With(s.authMiddleware).Post("/watch", s.handleWatch)
	} else {
		s.router.Post("/watch", s.handleWatch)
	}
	// /reprocess: auth first (so unauthorized callers don't consume rate/
	// in-flight budget), then rate limit, then the concurrency cap.
	s.router.With(s.authMiddleware, s.reprocessLimit, s.reprocessInflight).Post("/reprocess", s.handleReprocess)
	s.router.Get("/health", s.handleHealth)
	s.router.Get("/api/lookup/{txid}", s.handleLookup)

	s.httpServer = &http.Server{
		Addr: fmt.Sprintf(":%d", s.cfg.Port),
		// otelhttp.NewHandler starts (and ends) one span per inbound request
		// around the whole router. With telemetry disabled this uses the
		// global no-op TracerProvider, so Start/End are inert.
		Handler:      otelhttp.NewHandler(s.router, "merkle-api"),
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	return nil
}

// tracingRouteMiddleware renames the request's active OTEL span (started by
// the outer otelhttp.NewHandler wrapping s.router — see Init) to
// "METHOD route" and stamps the http.route attribute, once chi routing has
// resolved the matched pattern. Route patterns (e.g. "/api/lookup/{txid}")
// are used instead of the raw path so span names/attributes stay
// low-cardinality; unmatched requests (404s) are labeled "unmatched" —
// mirrors metrics.RoutePattern exactly so both signals agree.
//
// trace.SpanFromContext returns a no-op span when the context carries none
// (telemetry disabled), so SetName/SetAttributes are inert in that case.
func tracingRouteMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r)

		route := metrics.RoutePattern(r)
		span := trace.SpanFromContext(r.Context())
		span.SetName(r.Method + " " + route)
		span.SetAttributes(semconv.HTTPRoute(route))
	})
}

func (s *Server) Start(ctx context.Context) error {
	s.SetStarted(true)
	s.Logger.Info("starting API server", "port", s.cfg.Port)

	go func() {
		if err := s.httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			s.Logger.Error("HTTP server error", "error", err)
		}
	}()

	return nil
}

func (s *Server) Stop() error {
	s.Logger.Info("stopping API server")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s.SetStarted(false)
	return s.httpServer.Shutdown(ctx)
}

func (s *Server) Health() service.HealthStatus {
	status := "healthy"
	details := map[string]string{}

	if s.health != nil && !s.health.Healthy() {
		status = "unhealthy"
		details["backend"] = "disconnected"
	} else {
		details["backend"] = "connected"
	}

	return service.HealthStatus{
		Name:    "api-server",
		Status:  status,
		Details: details,
	}
}

// initReprocessGuards builds the /reprocess rate limiter and in-flight cap from
// config. Called from Init; also exercised directly by tests that drive the
// middleware without standing up a listener.
func (s *Server) initReprocessGuards() {
	if s.cfg.ReprocessRateLimitRps > 0 {
		s.reprocessLimiter = rate.NewLimiter(rate.Limit(s.cfg.ReprocessRateLimitRps), s.cfg.ReprocessBurst)
	}
	if s.cfg.MaxInflightReprocess > 0 {
		s.reprocessSem = make(chan struct{}, s.cfg.MaxInflightReprocess)
	}
}

// authMiddleware enforces a bearer token on the wrapped route. It fails OPEN
// when s.cfg.AuthToken is empty (auth disabled — see APIConfig.AuthToken and the
// startup warning in Init): the request passes through untouched. When a token
// is configured, the presented Authorization: Bearer <token> value is compared in
// constant time; a missing or mismatched token yields 401 without invoking the
// handler.
func (s *Server) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.AuthToken == "" {
			next.ServeHTTP(w, r)
			return
		}
		const bearerPrefix = "Bearer "
		presented := ""
		if auth := r.Header.Get("Authorization"); strings.HasPrefix(auth, bearerPrefix) {
			presented = strings.TrimPrefix(auth, bearerPrefix)
		}
		// ConstantTimeCompare returns 0 (not equal) when lengths differ; it avoids timing leaks about
		// token contents, but still reveals whether the lengths match.
		if subtle.ConstantTimeCompare([]byte(presented), []byte(s.cfg.AuthToken)) != 1 {
			writeJSON(w, http.StatusUnauthorized, ErrorResponse{Error: "unauthorized"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

// reprocessLimit token-bucket-throttles the wrapped route, returning 429 when
// the sustained rate is exceeded. A no-op passthrough when the limiter is
// disabled (api.reprocessRateLimitRps <= 0).
func (s *Server) reprocessLimit(next http.Handler) http.Handler {
	if s.reprocessLimiter == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.reprocessLimiter.Allow() {
			writeJSON(w, http.StatusTooManyRequests, ErrorResponse{
				Error: "reprocess rate limit exceeded",
			})
			return
		}
		next.ServeHTTP(w, r)
	})
}

// reprocessInflight caps concurrently-executing requests on the wrapped route
// using a non-blocking semaphore acquire (modeled on the batch-get semaphore in
// internal/block/subtree_processor.go): if the cap is reached the request gets
// 429 immediately rather than queueing. A no-op passthrough when the cap is
// disabled (api.maxInflightReprocess <= 0).
func (s *Server) reprocessInflight(next http.Handler) http.Handler {
	if s.reprocessSem == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case s.reprocessSem <- struct{}{}:
			defer func() { <-s.reprocessSem }()
			next.ServeHTTP(w, r)
		default:
			writeJSON(w, http.StatusTooManyRequests, ErrorResponse{
				Error: "too many concurrent reprocess requests",
			})
		}
	})
}

// requestLogLevel maps a response status onto the level its access-log line is
// emitted at: Debug under 400, Info for 4xx, Error for 5xx.
//
// Anything under 400 is the expected path, and its method, status, duration and
// route are already carried by merkle_http_requests_total /
// merkle_http_request_duration_seconds (see metrics.ChiMiddleware), which label
// by bounded chi route pattern rather than raw path — so a success line
// duplicates a metric instead of adding a queryable dimension, while costing one
// log record per request. 4xx stays at Info because 404 (unmatched), 401
// (authMiddleware) and 429 (reprocessLimit/reprocessInflight) are answered by
// middleware that logs nothing else, making this line their only record.
//
// A status of 0 means the handler returned without writing a header or body,
// which net/http turns into a 200 on the wire; treat it as success.
func requestLogLevel(status int) slog.Level {
	switch {
	case status >= 500:
		return slog.LevelError
	case status >= 400:
		return slog.LevelInfo
	default:
		return slog.LevelDebug
	}
}

// middlewareLogger creates a chi middleware that logs requests using slog, at a
// level derived from the response status (see requestLogLevel). Set
// LOG_LEVEL=debug to get the full access log, successes included.
func middlewareLogger(logger *slog.Logger) func(next http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)

			next.ServeHTTP(ww, r)

			// Log (which takes a ctx), not the level-specific ctx-less methods,
			// so a logger wrapped with logfields.NewTraceHandler (see
			// service.NewLogger) stamps this line with trace_id/span_id from
			// the request's OTEL span.
			logger.Log(
				r.Context(),
				requestLogLevel(ww.Status()),
				"request",
				"method", r.Method,
				"path", r.URL.Path,
				"status", ww.Status(),
				"duration", time.Since(start),
				logfields.RequestID(middleware.GetReqID(r.Context())),
			)
		})
	}
}
