package broker

import (
	"common/logging"
	"decentralized-api/apiconfig"
	"decentralized-api/mlnode"

	"github.com/productscience/inference/x/inference/types"
)

type Command interface {
	GetResponseChannelCapacity() int
}

type LockAvailableNode struct {
	Model       string
	Response    chan *Node
	SkipNodeIDs []string
}

func (g LockAvailableNode) GetResponseChannelCapacity() int {
	return cap(g.Response)
}

type ReleaseNode struct {
	NodeId          string
	RegistrationSeq uint64
	Outcome         InferenceResult
	Response        chan bool
}

func (r ReleaseNode) GetResponseChannelCapacity() int {
	return cap(r.Response)
}

// GetNodesCommand retrieves all nodes from the broker and returns them as copies
type GetNodesCommand struct {
	Response chan []NodeResponse
}

func NewGetNodesCommand() GetNodesCommand {
	return GetNodesCommand{
		Response: make(chan []NodeResponse, 2),
	}
}

func (c GetNodesCommand) GetResponseChannelCapacity() int {
	return cap(c.Response)
}

func (c GetNodesCommand) Execute(b *Broker) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	nodeResponses := make([]NodeResponse, 0, len(b.nodes))
	for _, nodeWithState := range b.nodes {
		// --- Deep copy Node ---
		nodeCopy := nodeWithState.Node // Start with a shallow copy

		// Deep copy Models map
		if nodeWithState.Node.Models != nil {
			nodeCopy.Models = make(map[string]ModelArgs, len(nodeWithState.Node.Models))
			for model, modelArgs := range nodeWithState.Node.Models {
				newArgs := make([]string, len(modelArgs.Args))
				copy(newArgs, modelArgs.Args)
				nodeCopy.Models[model] = ModelArgs{
					Args:          newArgs,
					ModelOverride: copyModelOverride(modelArgs.ModelOverride),
				}
			}
		}

		// Deep copy Hardware slice
		if nodeWithState.Node.Hardware != nil {
			nodeCopy.Hardware = make([]apiconfig.Hardware, len(nodeWithState.Node.Hardware))
			copy(nodeCopy.Hardware, nodeWithState.Node.Hardware)
		}

		// --- Deep copy NodeState ---
		stateCopy := nodeWithState.State // Start with a shallow copy

		if status, ok := b.link.Status(mlnode.NodeID(nodeWithState.Node.Id)); ok {
			stateCopy.Link = &status
			stateCopy.StatusTimestamp = status.HealthSince
			if status.HardwareStatus() == types.HardwareNodeStatus_FAILED {
				stateCopy.FailureReason = status.Reason
			}
		}

		nodeCopy.RegistrationSeq = nodeWithState.State.RegistrationSeq

		nodeResponses = append(nodeResponses, NodeResponse{
			Node:  nodeCopy,
			State: stateCopy,
		})
	}
	logging.Debug("Got nodes", types.Nodes, "size", len(nodeResponses))
	c.Response <- nodeResponses
}

// InferenceResult is the outcome of one inference request that a node lock reports at release.
type InferenceResult interface {
	IsSuccess() bool
	GetMessage() string
	// Kind classifies the outcome for the link's health evidence.
	Kind() mlnode.OutcomeKind
}

type InferenceSuccess struct {
}

// InferenceError is a failed inference request. OutcomeKind is what failed; the zero value, which is the success kind, is reported as a transport error.
type InferenceError struct {
	Message     string
	OutcomeKind mlnode.OutcomeKind
}

func (i InferenceSuccess) IsSuccess() bool {
	return true
}

func (i InferenceSuccess) GetMessage() string {
	return "Success"
}

func (i InferenceError) IsSuccess() bool {
	return false
}

func (i InferenceError) GetMessage() string {
	return i.Message
}

// Kind is always the success kind.
func (i InferenceSuccess) Kind() mlnode.OutcomeKind {
	return mlnode.OutcomeSuccess
}

// Kind is the failure kind of the request, or a transport error when none was set.
func (i InferenceError) Kind() mlnode.OutcomeKind {
	if i.OutcomeKind == mlnode.OutcomeSuccess {
		return mlnode.OutcomeTransportError
	}
	return i.OutcomeKind
}

type SyncNodesCommand struct {
	Response chan bool
}

func NewSyncNodesCommand() SyncNodesCommand {
	return SyncNodesCommand{
		Response: make(chan bool, 2),
	}
}

func (s SyncNodesCommand) GetResponseChannelCapacity() int {
	return cap(s.Response)
}

type PocStatus string

const (
	PocStatusIdle       PocStatus = "IDLE"
	PocStatusGenerating PocStatus = "GENERATING"
	PocStatusValidating PocStatus = "VALIDATING"
)
