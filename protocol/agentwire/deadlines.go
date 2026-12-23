package agentwire

import "time"

// AgentHandlerTimeout bounds one command handler on the agent. When it fires
// the agent abandons the handler and reports an error that never claims the
// mutation did not start.
const AgentHandlerTimeout = 3 * time.Minute

// AgentKubernetesWriteTimeout bounds one Kubernetes write handler on the agent
// (apply, create, patch, delete, restart), from its dispatch and the
// policy-fence wait included. When it ends the write's context is cancelled
// and the handler answers its own error, which never claims the mutation did
// not start.
const AgentKubernetesWriteTimeout = 2 * time.Minute

// DefaultCommandWait is how long the API waits for a command result unless
// AGENT_COMMAND_TIMEOUT overrides it. It leaves 30s above the agent's
// Kubernetes write budget (AgentKubernetesWriteTimeout), so a write handler
// that uses its whole budget still answers in time, and the API drain
// (5s + wait + 5s + 10s gRPC) stays inside the chart's 180s termination grace.
const DefaultCommandWait = MaxCommandWait

// MaxCommandWait caps AGENT_COMMAND_TIMEOUT. The API must stop waiting before
// the agent abandons the handler: the API then records the outcome as unknown,
// rather than receiving an abandonment error for a write that may still land.
// The agent starts its bound later than the API starts its wait, so a strictly
// shorter API wait is enough; the margin absorbs queueing and clock jitter.
const MaxCommandWait = AgentHandlerTimeout - 30*time.Second // 2m30s

// AgentMaintenanceActionTimeout bounds the wait for its turn, the reads and the
// effect of one mount or node maintenance action on the agent, from the moment
// the maintenance takes the command up, and AgentMaintenanceCheckpointTimeout
// the journal write that ends it. Together they end before the API's step
// worker stops waiting: a read that hangs is then answered as a read to
// repeat, instead of leaving a step whose outcome the API does not know and
// never repeats. Every action has the bound, since one that hangs keeps the
// next step waiting for its turn. A start has AgentMaintenanceStartTimeout
// instead: it runs with no operation going on, so it keeps no step waiting, and
// its plan reads far more than a step does; it ends before the request that
// asked for it.
const (
	AgentMaintenanceActionTimeout     = 35 * time.Second
	AgentMaintenanceStartTimeout      = 50 * time.Second
	AgentMaintenanceCheckpointTimeout = 5 * time.Second
)
