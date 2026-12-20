package broker

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

	"decentralized-api/apiconfig"

	"github.com/productscience/inference/x/inference/types"
)

type ModelDeployment struct {
	GovernanceID string
	LoadModel    string
	LoadCommit   string
	Args         []string
}

func (b *Broker) ResolveModelDeployment(model types.Model, local ModelArgs) ModelDeployment {
	args := b.MergeModelArgs(model.ModelArgs, local.Args)
	deployment := ModelDeployment{
		GovernanceID: model.Id,
		LoadModel:    model.Id,
		Args:         args,
	}
	if local.ModelOverride == nil {
		return deployment
	}

	deployment.LoadModel = local.ModelOverride.HfRepo
	deployment.LoadCommit = local.ModelOverride.HfCommit
	deployment.Args = removeDeploymentArgs(args)
	if deployment.LoadCommit != "" {
		deployment.Args = append(deployment.Args, "--revision", deployment.LoadCommit)
	}
	deployment.Args = append(deployment.Args, "--served-model-name", deployment.GovernanceID)
	return deployment
}

func (d ModelDeployment) Fingerprint() string {
	encoded, _ := json.Marshal(d)
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}

func removeDeploymentArgs(args []string) []string {
	cleaned := make([]string, 0, len(args))
	for i := 0; i < len(args); i++ {
		key := strings.SplitN(args[i], "=", 2)[0]
		if !isDeploymentArg(key) {
			cleaned = append(cleaned, args[i])
			continue
		}
		if strings.Contains(args[i], "=") {
			continue
		}
		if key == "--served-model-name" {
			for i+1 < len(args) && !strings.HasPrefix(args[i+1], "--") {
				i++
			}
		} else if i+1 < len(args) && !strings.HasPrefix(args[i+1], "--") {
			i++
		}
	}
	return cleaned
}

func isDeploymentArg(key string) bool {
	return key == "--model" || key == "--revision" || key == "--served-model-name"
}

func loadedModelsContain(loadedModels []string, expected string) bool {
	for _, loaded := range loadedModels {
		if loaded == expected {
			return true
		}
	}
	return false
}

func modelArgsFromConfig(config apiconfig.ModelConfig) ModelArgs {
	return ModelArgs{
		Args:          append([]string(nil), config.Args...),
		ModelOverride: copyModelOverride(config.ModelOverride),
	}
}

func copyModelOverride(override *apiconfig.ModelOverride) *apiconfig.ModelOverride {
	if override == nil {
		return nil
	}
	copy := *override
	return &copy
}

// assignedModelRemoved reports whether the edit drops the model the chain assigned to the node, so DAPI waits for a new chain assignment instead of deploying a fallback.
func assignedModelRemoved(epochMLNodes map[string]types.MLNodeInfo, oldModels, newModels map[string]ModelArgs) bool {
	_, oldOK := ResolveNodeModelID(epochMLNodes, oldModels)
	_, newOK := ResolveNodeModelID(epochMLNodes, newModels)
	return oldOK && !newOK
}

func (b *Broker) noteStaleApplied(nodeID string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.staleApplied == nil {
		b.staleApplied = make(map[string]struct{})
	}
	b.staleApplied[nodeID] = struct{}{}
}

func (b *Broker) hasStaleApplied(nodeID string) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	_, ok := b.staleApplied[nodeID]
	return ok
}

func (b *Broker) clearStaleApplied(nodeID string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.staleApplied, nodeID)
}
