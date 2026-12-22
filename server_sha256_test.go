package ingot

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	awsv4 "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/fil-forge/ingot/config"
	"github.com/fil-forge/ingot/iam"
	"github.com/fil-forge/libforge/identity"
	v4 "github.com/fil-forge/versitygw/aws/signer/v4"
	"github.com/fil-forge/versitygw/backend"
	"github.com/fil-forge/versitygw/s3api/utils"
	"github.com/fil-forge/versitygw/s3err"
	"github.com/fil-forge/versitygw/s3response"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// putBodyRecorder is a backend that answers every PutObject, recording
// whether its body was versitygw's signed-payload SHA-256 reader.
type putBodyRecorder struct {
	backend.BackendUnsupported
	mu      sync.Mutex
	payload []bool
}

// GetBucketAcl answers no ACL, as s3frontend does for a bucket it holds.
func (r *putBodyRecorder) GetBucketAcl(context.Context, *s3.GetBucketAclInput) ([]byte, error) {
	return nil, nil
}

// GetObjectLockConfiguration answers that the bucket has no lock
// configuration.
func (r *putBodyRecorder) GetObjectLockConfiguration(context.Context, string) ([]byte, error) {
	return nil, s3err.GetAPIError(s3err.ErrObjectLockConfigurationNotFound)
}

func (r *putBodyRecorder) PutObject(_ context.Context, in s3response.PutObjectInput) (s3response.PutObjectOutput, error) {
	hr, ok := in.Body.(*utils.HashReader)
	if _, err := io.Copy(io.Discard, in.Body); err != nil {
		return s3response.PutObjectOutput{}, err
	}
	r.mu.Lock()
	r.payload = append(r.payload, ok && hr.Type() == utils.HashTypeSha256Hex)
	r.mu.Unlock()
	return s3response.PutObjectOutput{ETag: `"etag"`}, nil
}

func (r *putBodyRecorder) last(t *testing.T) bool {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	require.NotEmpty(t, r.payload, "PutObject was not called")
	return r.payload[len(r.payload)-1]
}

// TestBuildS3API_SignedPayloadReachesBackend pins what s3frontend relies on
// to hash a PUT body's SHA-256 once: a header-signed PutObject's body reaches
// the backend as the reader versitygw checks the signed payload hash with,
// and the requests that have no such check, or hide it, do not.
func TestBuildS3API_SignedPayloadReachesBackend(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rec := &putBodyRecorder{}
	id, err := identity.New("", "did:web:ingot.test")
	require.NoError(t, err)
	const secret = "putsecret"
	svc := secretIAM{Service: iam.New(neverAuthorizer{}, iam.NewKeyProofs(), iam.NewVerificationKeyCache(), iam.NewTenantCache()), secret: secret}
	cfg := config.ServerConfig{Region: "us-east-1", MaxConnections: 16, MaxRequests: 16}
	api, err := buildS3API(rec, cfg, svc, id, zap.NewNop())
	require.NoError(t, err)
	addr := serveS3API(t, api)

	body := []byte("the object body")
	sum := sha256.Sum256(body)
	payloadHash := hex.EncodeToString(sum[:])
	creds := awsv4.Credentials{AccessKeyID: "putkey", SecretAccessKey: secret}
	newReq := func(t *testing.T) *http.Request {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, "http://"+addr+"/photos/k", bytes.NewReader(body))
		require.NoError(t, err)
		return req
	}
	sign := func(t *testing.T, req *http.Request, hash string, headers ...string) {
		t.Helper()
		req.Header.Set("X-Amz-Content-Sha256", hash)
		_, err := v4.NewSigner().SignHTTP(ctx, creds, req, hash, "s3", cfg.Region, time.Now(),
			append([]string{"host", "x-amz-content-sha256", "x-amz-date"}, headers...),
			func(o *v4.SignerOptions) { o.DisableURIPathEscaping = true })
		require.NoError(t, err)
	}
	send := func(t *testing.T, req *http.Request) {
		t.Helper()
		res, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer res.Body.Close()
		out, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, res.StatusCode, string(out))
	}

	t.Run("a header-signed payload is the payload hash reader", func(t *testing.T) {
		req := newReq(t)
		sign(t, req, payloadHash)
		send(t, req)
		require.True(t, rec.last(t))
	})

	t.Run("an unsigned payload is not", func(t *testing.T) {
		req := newReq(t)
		sign(t, req, "UNSIGNED-PAYLOAD")
		send(t, req)
		require.False(t, rec.last(t))
	})

	t.Run("a signed payload under a Content-MD5 is not", func(t *testing.T) {
		req := newReq(t)
		md := md5.Sum(body)
		req.Header.Set("Content-MD5", base64.StdEncoding.EncodeToString(md[:]))
		sign(t, req, payloadHash, "content-md5")
		send(t, req)
		require.False(t, rec.last(t))
	})

	t.Run("a presigned request is not", func(t *testing.T) {
		req := newReq(t)
		q := req.URL.Query()
		q.Set("X-Amz-Expires", "300")
		req.URL.RawQuery = q.Encode()
		u, _, _, err := v4.NewSigner().PresignHTTP(ctx, creds, req, "UNSIGNED-PAYLOAD", "s3", cfg.Region, time.Now(),
			[]string{"host"}, func(o *v4.SignerOptions) { o.DisableURIPathEscaping = true })
		require.NoError(t, err)
		pre, err := http.NewRequestWithContext(ctx, http.MethodPut, u, bytes.NewReader(body))
		require.NoError(t, err)
		send(t, pre)
		require.False(t, rec.last(t))
	})
}
