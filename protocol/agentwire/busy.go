package agentwire

import "strings"

// AgentBusyPrefix starts every ErrorResponse of an agent that did not serve a
// command for lack of room: its command queue is full, its waiting results hold
// too much, or it runs too many pod log reads (LogReadBusy). A read answered so
// was not answered: the API asks again or reports the read failed, and never
// takes it for the refusal of an older agent.
const AgentBusyPrefix = "agent busy: "

// IsAgentBusy reports whether message is the error of a busy agent.
func IsAgentBusy(message string) bool { return strings.HasPrefix(message, AgentBusyPrefix) }
