package agentwire

// LogReadBusy starts the error of a get_logs_request the agent answered
// without reading, because it already runs as many pod log reads as it allows
// (docs/specs/agent-log-access.md, criterion 24). The API's POST route answers
// it with 429 and the log stream skips that poll.
const LogReadBusy = AgentBusyPrefix + "too many pod log reads running"

// LogScopeRefusal starts the error of a get_logs_request for a namespace the
// agent does not read logs in. The pod log routes answer it with 403
// (docs/specs/agent-log-access.md, criterion 13); APIs in the field match
// these bytes, so they never change.
const LogScopeRefusal = "namespace is outside the agent's log scope"
