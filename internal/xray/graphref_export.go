package xray

import (
	"context"

	"github.com/google/go-containerregistry/pkg/authn"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// The OCI side of a mental_map cell, for the snapshot server, which carries no
// CellSyncer: the same digest-pinned pull and the same pull-secret keychain.

// GraphRefDataKey is the Data key of a digest-pinned OCI reference to a graph.
const GraphRefDataKey = graphRefDataKey

// GraphDataKey is the Data key of an inline graph (base64).
const GraphDataKey = graphDataKey

// PullGraphArtifact pulls the graph file a digest-pinned reference names, with
// the credentials of the dockerconfigjson Secret in namespace (none = the
// process's docker config).
func PullGraphArtifact(ctx context.Context, c client.Reader, namespace, pullSecret, ref string) ([]byte, error) {
	digest, err := parseGraphRef(ref)
	if err != nil {
		return nil, err
	}
	var kc authn.Keychain
	kc, err = pullKeychain(ctx, c, namespace, pullSecret)
	if err != nil {
		return nil, err
	}
	return fetchGraphArtifact(ctx, digest, kc)
}
