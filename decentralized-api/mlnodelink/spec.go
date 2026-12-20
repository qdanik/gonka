package mlnodelink

import (
	"slices"

	"decentralized-api/mlnodelink/mlnodeapi"

	"github.com/productscience/inference/x/inference/types"
)

type (
	// Endpoint is where the control and serving planes of an ML node are reached.
	Endpoint = mlnodeapi.Endpoint
	// Deployment is what vLLM should run.
	Deployment = mlnodeapi.Deployment
)

// NodeID identifies an ML node in the link.
type NodeID string

// noNode is the NodeID of no node.
const noNode NodeID = ""

// noNodeNum is the node_id of a verdict callback that does not name its executor; node numbers start at 1.
const noNodeNum uint64 = 0

// Mode is what an ML node should be doing, or is doing.
type Mode uint8

// Modes of an ML node; ModeUnknown is no mode known yet.
const (
	ModeUnknown Mode = iota
	ModeStopped
	ModeInference
	ModePoCGenerate
	ModePoCValidate
)

// PoCStart holds the parameters of a PoC generation start.
// NodeNum is the node_id sent to the ML node and CallbackURL is sent as it is.
type PoCStart struct {
	BlockHeight int64
	BlockHash   string
	PublicKey   string
	CallbackURL string
	TotalNodes  int
	NodeNum     uint64
	Model       string
	SeqLen      int64
	DecodeSteps int64
	Scheme      types.PocScheme
	StrongerRng bool
	WindDown    bool
}

// Desired is what the broker wants an ML node to do.
// Deployment is used by [ModeInference] and [ModePoCValidate], where vLLM stays up. PoC is used by [ModePoCGenerate].
type Desired struct {
	Mode       Mode
	Deployment Deployment
	PoC        *PoCStart
	Stage      int64
}

// equal reports whether two desired states ask for the same thing; an empty argument list equals none.
func (d Desired) equal(other Desired) bool {
	same := d.Mode == other.Mode && d.Stage == other.Stage &&
		sameDeployment(d.Deployment, other.Deployment) && (d.PoC == nil) == (other.PoC == nil)
	return same && (d.PoC == nil || *d.PoC == *other.PoC)
}

// sameDeployment reports whether two deployments run the same vLLM; an empty argument list equals none.
func sameDeployment(a, b Deployment) bool {
	return a.GovernanceID == b.GovernanceID && a.LoadModel == b.LoadModel && a.LoadCommit == b.LoadCommit && a.Fingerprint == b.Fingerprint && slices.Equal(a.Args, b.Args)
}

// runsVLLM reports whether a desired mode keeps vLLM up, so serving evidence applies and a restart makes sense.
func (m Mode) runsVLLM() bool {
	return m == ModeInference || m == ModePoCValidate
}

// Spec is the input contract for one ML node.
// NodeNum is echoed by verdict callbacks as node_id; MaxConcurrent is the node's configured inference limit.
type Spec struct {
	// AppliedFingerprint is the fingerprint of the deployment a previous dapi run applied; it seeds a node that has no progress yet.
	AppliedFingerprint string
	Node               NodeID
	NodeNum            uint64
	Endpoint           Endpoint
	MaxConcurrent      int
	Desired            Desired
}
