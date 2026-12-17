package ingot

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/aws/smithy-go"
	hiltclient "github.com/fil-forge/hilt/pkg/client"
	contentcmds "github.com/fil-forge/libforge/commands/content"
	s3 "github.com/fil-forge/libforge/commands/s3"
	s3req "github.com/fil-forge/libforge/commands/s3/request"
	"github.com/fil-forge/libforge/identity"
	"github.com/fil-forge/ucantone/did"
	"github.com/fil-forge/ucantone/multikey/ed25519"
	"github.com/fil-forge/ucantone/ucan"
	"github.com/fil-forge/ucantone/ucan/container"
	"github.com/fil-forge/ucantone/ucan/delegation"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/fil-forge/ingot/config"
	"github.com/fil-forge/ingot/iam"
	ingottesting "github.com/fil-forge/ingot/testing"
)

// grantingAuthorizer answers every authorize with res and proofs, and counts
// the calls.
type grantingAuthorizer struct {
	res    *s3req.AuthorizeOK
	proofs []ucan.Delegation
	calls  atomic.Int32
}

func (a *grantingAuthorizer) AuthorizeRequest(context.Context, s3.Request, ...hiltclient.MethodOption) (*s3req.AuthorizeOK, ucan.Container, error) {
	a.calls.Add(1)
	return a.res, container.New(container.WithDelegations(a.proofs...)), nil
}

// TestBuildS3API_RevokedAuthorizationIsSlowDown drives a request whose
// authorization names a grant seen revoked through the real versitygw route
// table: the client is answered 503 SlowDown, which its SDK retries, and no
// handler runs.
func TestBuildS3API_RevokedAuthorizationIsSlowDown(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	bucket, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	tenant, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	key, err := ed25519.GenerateIssuer()
	require.NoError(t, err)
	root, err := contentcmds.Retrieve.Delegate(bucket, tenant.DID(), bucket.DID(), delegation.WithNoExpiration())
	require.NoError(t, err)
	grant, err := contentcmds.Retrieve.Delegate(tenant, key.DID(), bucket.DID(), delegation.WithNoExpiration())
	require.NoError(t, err)

	bucketID := bucket.DID()
	authz := &grantingAuthorizer{
		res: &s3req.AuthorizeOK{
			Bucket:      &bucketID,
			Tenant:      tenant.DID(),
			Permissions: s3.PermissionSet{Entries: map[did.DID][]string{key.DID(): {"s3:ListBucket"}}},
			Keys:        s3.KeySet{Entries: map[did.DID][]s3.VerificationKey{key.DID(): {{Kind: s3.KeyKindSigV4, Data: []byte("dk")}}}},
		},
		proofs: []ucan.Delegation{root, grant},
	}
	proofs, keys, tenants := iam.NewKeyProofs(), iam.NewVerificationKeyCache(), iam.NewTenantCache()
	svc := iam.New(authz, proofs, keys, tenants)
	t.Cleanup(func() { require.NoError(t, svc.Shutdown()) })
	// The tenant revoked the key's grant, and the answer still names it.
	require.Empty(t, iam.NewRevoker(proofs, keys, tenants, nil).Revoke(grant.Link(), tenant.DID()))

	id, err := identity.New("", "did:web:ingot.test")
	require.NoError(t, err)
	cfg := config.ServerConfig{Region: "us-east-1", MaxConnections: 16, MaxRequests: 16}
	// No backend: a request that reached a handler would fail on it.
	api, err := buildS3API(nil, cfg, svc, id, zap.NewNop())
	require.NoError(t, err)
	addr := serveS3API(t, api)

	_, err = ingottesting.ListKeys(ctx, ingottesting.Config{
		Endpoint:  "http://" + addr,
		AccessKey: key.DID().Identifier(),
		SecretKey: "secret",
		Region:    cfg.Region,
	}, "bucket")
	var apiErr smithy.APIError
	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, "SlowDown", apiErr.ErrorCode())
	var httpErr *smithyhttp.ResponseError
	require.True(t, errors.As(err, &httpErr), "the error carries no HTTP response: %v", err)
	require.Equal(t, http.StatusServiceUnavailable, httpErr.HTTPStatusCode())
	require.Greater(t, authz.calls.Load(), int32(1), "the SDK sent the request again, and each attempt reached Hilt")
}
