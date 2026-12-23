package rgwadmin

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"net"
	"regexp"
	"time"

	"github.com/ceph/go-ceph/rgw/admin"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// Config wires an Executor.
type Config struct {
	// Enabled is AGENT_RGW_ADMIN_OPS_ENABLED (the chart's objectStorage.adminOps.enabled).
	Enabled bool
	// AgentNamespace is the agent's own namespace, where the admin user lives.
	AgentNamespace string
	// Roots is the trust pool (LoadRoots); nil trusts nothing.
	Roots *x509.CertPool
	Kube  Kube
	// Dial and Timeouts are test seams; zero values mean the production ones.
	Dial     func(ctx context.Context, network, addr string) (net.Conn, error)
	Timeouts *timeouts
	// Now is the clock of rgw_bucket_traffic's window; nil means time.Now.
	Now func() time.Time
}

// Executor runs the rgw_ operations (docs/specs/rgw-admin-operations.md).
type Executor struct {
	enabled        bool
	agentNamespace string
	roots          *x509.CertPool
	kube           Kube
	dial           func(ctx context.Context, network, addr string) (net.Conn, error)
	timeouts       timeouts
	now            func() time.Time
}

// New builds the executor. It holds no credentials: every operation reads them.
func New(cfg Config) *Executor {
	roots := cfg.Roots
	if roots == nil {
		roots = x509.NewCertPool()
	}
	t := defaultTimeouts()
	if cfg.Timeouts != nil {
		t = *cfg.Timeouts
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &Executor{enabled: cfg.Enabled, agentNamespace: cfg.AgentNamespace, roots: roots, kube: cfg.Kube, dial: cfg.Dial, timeouts: t, now: now}
}

// Enabled reports whether admin operations are turned on for this agent.
func (e *Executor) Enabled() bool { return e != nil && e.enabled }

var dnsLabel = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)

// Execute runs one rgw_ operation of the store named in args, in the store's
// namespace. It returns the JSON of an api/pkg/rgwadmin Result; every failure
// is an *Error and the output is then empty, except for a bucket write that
// failed after its guard read, whose output holds the read (Result.Before, and
// RateLimitBefore) and never a gateway text.
func (e *Executor) Execute(ctx context.Context, namespace, op string, args map[string]string) (string, string, error) {
	out, err := e.execute(ctx, namespace, op, args)
	if err != nil {
		code, _ := CodeOf(err)
		// Only a bucket write that failed after its guard read has an output: what the bucket held, for the audit.
		return out, api.Status(code), err
	}
	return out, "", nil
}

func (e *Executor) execute(ctx context.Context, namespace, op string, args map[string]string) (string, error) {
	mutation := !api.IsReadOnly(op)
	if e == nil || !e.enabled {
		return "", refuse(api.CodeDisabled, mutation)
	}
	if api.Validate(op, args) != nil || !dnsLabel.MatchString(namespace) {
		return "", refuse(api.CodeInvalidArguments, mutation)
	}
	run, known := operations[op]
	if !known {
		return "", refuse(api.CodeInvalidArguments, mutation)
	}
	t, err := e.resolveStore(ctx, namespace, args, mutation)
	if err != nil {
		return "", err
	}
	// A bucket write judges its own bucket and, for a link, its target user after the guard read.
	if mutation && !api.IsBucketWrite(op) {
		if err := e.checkNotManaged(ctx, t, args[api.ArgUID]); err != nil {
			return "", err
		}
	}
	creds, err := e.readCredentials(ctx, t, mutation)
	if err != nil {
		return "", err
	}
	s := e.newSession(t, creds, op)
	result, err := run(ctx, s, args)
	if err != nil {
		if api.IsBucketWrite(op) && result.Before != nil {
			if out, jerr := json.Marshal(api.Result{Before: result.Before, RateLimitBefore: result.RateLimitBefore, After: result.After}); jerr == nil {
				return string(out), err
			}
		}
		return "", err
	}
	out, jerr := json.Marshal(result)
	if jerr != nil {
		return "", refuse(api.CodeInvalidResponse, mutation)
	}
	return string(out), nil
}

// session is one operation's connection to the gateway. The credentials live
// here and nowhere else.
type session struct {
	e        *Executor
	t        target
	creds    credentials
	op       string
	mutation bool
	nameIdx  int
	bounds   timeouts
	gc       *gatewayClient
	api      *admin.API
}

func (e *Executor) newSession(t target, creds credentials, op string) *session {
	s := &session{e: e, t: t, creds: creds, op: op, mutation: !api.IsReadOnly(op), bounds: e.timeouts}
	s.connect()
	return s
}

func (s *session) connect() {
	names := s.t.tlsNames()
	s.gc = &gatewayClient{client: newHTTPClient(s.e.roots, names[s.nameIdx], s.e.dial, s.bounds)}
	// New fails only for an empty endpoint or key, which cannot happen here.
	s.api, _ = admin.New(s.t.url(), s.creds.accessKey, s.creds.secretKey, s.gc)
}

// fork gives a list worker its own client on the name that already worked.
func (s *session) fork() *session {
	c := &session{e: s.e, t: s.t, creds: s.creds, op: s.op, mutation: s.mutation, nameIdx: s.nameIdx, bounds: s.bounds}
	c.connect()
	return c
}

// call runs one gateway request under the per-call bound. A certificate that is
// valid for another name the store may carry (the .svc.cluster.local form, the
// advertised DNS name) is tried before the call counts as unverified; that
// handshake fails before any request is written, so the retry is safe.
func (s *session) call(ctx context.Context, f func(ctx context.Context, a *admin.API) error) error {
	for {
		s.gc.reset()
		cctx, cancel := context.WithTimeout(ctx, s.bounds.call)
		err := f(cctx, s.api)
		cancel()
		if err == nil {
			return nil
		}
		if isHostnameMismatch(err) && !s.gc.written() && s.nameIdx+1 < len(s.t.tlsNames()) {
			s.nameIdx++
			s.connect()
			continue
		}
		return s.gc.classify(err, s.op)
	}
}
