package mlnodelink

import (
	"time"

	"decentralized-api/mlnodelink/mlnodeapi"
)

// plane is the part of an ML node an observation is about.
type plane uint8

const (
	planeControl plane = iota
	planeServing
)

// source is where an observation came from.
type source uint8

const (
	sourceProbe source = iota
	sourceTraffic
)

// observation is one piece of evidence about an ML node.
type observation struct {
	At time.Time
	// Started is when the request was sent, for probes.
	Started time.Time
	plane   plane
	OK      bool
	source  source
	// CountsAsError is false for failures that are not evidence about the node, such as a request timeout or a 4xx.
	CountsAsError bool
	Reason        string
	// State and PoC are set on a successful control probe.
	State *mlnodeapi.State
	PoC   *mlnodeapi.PoCStatusResponseV2
}
