//go:build itest

package itest

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc64"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// awsCLIImage pins the unmodified AWS CLI v2 the round trip is driven with.
// Bump deliberately: the CLI's defaults are the surface under test — the
// 8 MiB multipart switchover and the request checksums it sends unasked
// (CRC64NVME declared on CreateMultipartUpload and carried per part, as of
// this version; earlier 2.23+ releases sent CRC32).
const awsCLIImage = "amazon/aws-cli:2.36.44"

// TestForgeAWSCLI drives a real, unmodified `aws s3 cp` against the
// forge-mode ingot: a 20 MiB object crosses the CLI's 8 MiB multipart
// switchover, so the CLI itself chooses multipart (three parts: 8, 8 and 4 MiB) and
// sends its default per-part checksums — the client behavior the Go SDK
// conformance tables cannot stand in for. The CLI runs in its official
// image, reaching ingot's host-mapped port through host.docker.internal;
// the uploaded bytes come back byte-exact, HEAD reports a 3-part ETag, and
// the object carries the full-object checksum the CLI declared.
func TestForgeAWSCLI(t *testing.T) {
	s, endpoint := sharedForgeStack(t)
	ctx := t.Context()
	accessKey, secretKey := hiltProvisionTenant(t, ctx, s, "awscli")

	// The CLI container sees the host's mapped ingot port, not 127.0.0.1.
	ep, err := url.Parse(endpoint)
	require.NoError(t, err, "parse ingot endpoint %q", endpoint)
	containerEndpoint := "http://host.docker.internal:" + ep.Port()

	const size = 20 << 20
	const bucket, key = "awscli", "big/obj.bin"
	want := patternBytes(size)
	work := t.TempDir()
	inPath := filepath.Join(work, "in.bin")
	require.NoError(t, os.WriteFile(inPath, want, 0o644), "write input")

	// Path-style addressing: the CLI defaults to virtual-host style for a
	// hostname endpoint, and bucket.host.docker.internal does not resolve.
	// Everything else is the CLI's own default behavior.
	script := strings.Join([]string{
		"set -eu",
		"exec > /work/run.log 2>&1",
		"aws configure set default.s3.addressing_style path",
		fmt.Sprintf("aws --endpoint-url %q s3 mb s3://%s", containerEndpoint, bucket),
		fmt.Sprintf("aws --endpoint-url %q s3 cp /work/in.bin s3://%s/%s", containerEndpoint, bucket, key),
		fmt.Sprintf("aws --endpoint-url %q s3api head-object --bucket %s --key %s --checksum-mode ENABLED > /work/head.json", containerEndpoint, bucket, key),
		fmt.Sprintf("aws --endpoint-url %q s3 cp s3://%s/%s /work/out.bin", containerEndpoint, bucket, key),
		"md5sum /work/in.bin /work/out.bin",
	}, "\n")

	t.Logf("running %s against %s", awsCLIImage, containerEndpoint)
	cli, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:      awsCLIImage,
			Entrypoint: []string{"/bin/sh"},
			Cmd:        []string{"-c", script},
			Env: map[string]string{
				"AWS_ACCESS_KEY_ID":         accessKey,
				"AWS_SECRET_ACCESS_KEY":     secretKey,
				"AWS_DEFAULT_REGION":        forgeRegion,
				"AWS_EC2_METADATA_DISABLED": "true",
				"AWS_PAGER":                 "",
			},
			Files: []testcontainers.ContainerFile{{
				HostFilePath:      inPath,
				ContainerFilePath: "/work/in.bin",
				FileMode:          0o644,
			}},
			HostConfigModifier: func(hc *container.HostConfig) {
				// Docker Desktop resolves host.docker.internal on its own;
				// Docker Engine (CI) needs the host-gateway alias.
				hc.ExtraHosts = append(hc.ExtraHosts, "host.docker.internal:host-gateway")
			},
			WaitingFor: wait.ForExit().WithExitTimeout(10 * time.Minute),
		},
		Started: true,
	})
	if cli != nil {
		t.Cleanup(func() { _ = cli.Terminate(context.Background()) })
	}
	require.NoError(t, err, "run aws-cli container")
	state, err := cli.State(ctx)
	require.NoError(t, err, "aws-cli container state")
	logs := string(fileFromContainer(t, ctx, cli, "/work/run.log"))
	require.Zero(t, state.ExitCode, "aws-cli script exited %d:\n%s", state.ExitCode, logs)
	t.Logf("aws-cli output:\n%s", logs)

	got := fileFromContainer(t, ctx, cli, "/work/out.bin")
	require.Equal(t, want, got, "aws s3 cp round trip mismatch")

	var head struct {
		ContentLength     int64  `json:"ContentLength"`
		ETag              string `json:"ETag"`
		ChecksumCRC64NVME string `json:"ChecksumCRC64NVME"`
		ChecksumType      string `json:"ChecksumType"`
	}
	headJSON := fileFromContainer(t, ctx, cli, "/work/head.json")
	require.NoError(t, json.Unmarshal(headJSON, &head), "parse head-object output")
	t.Logf("head-object:\n%s", headJSON)
	require.Equal(t, int64(size), head.ContentLength, "head-object ContentLength")
	// 20 MiB at the CLI's default 8 MiB part size is three parts (8, 8 and
	// 4 MiB): the CLI chose multipart on its own, and ingot completed it.
	et := strings.Trim(head.ETag, `"`)
	require.True(t, strings.HasSuffix(et, "-3"), "head-object ETag = %q, want a 3-part multipart ETag", et)
	// The CLI declared CRC64NVME on CreateMultipartUpload and sent a value
	// per part without being asked. The reported full-object checksum must be
	// the CRC64NVME of the plaintext. That alone cannot tell the declared
	// path from ingot's own fallback (an undeclared session derives the same
	// CRC64NVME), so the session row is checked too: its algorithm is what
	// the client's CreateMultipartUpload carried, and only a declared session
	// validates the client's per-part and final values.
	wantSum := crc64NVMEBase64(want)
	require.Equal(t, wantSum, head.ChecksumCRC64NVME, "head-object checksum = %q/%q, want %q/FULL_OBJECT (CRC64NVME of the plaintext)", head.ChecksumCRC64NVME, head.ChecksumType, wantSum)
	require.Equal(t, "FULL_OBJECT", head.ChecksumType, "head-object checksum = %q/%q, want %q/FULL_OBJECT (CRC64NVME of the plaintext)", head.ChecksumCRC64NVME, head.ChecksumType, wantSum)
	declared := ingotSQL(t, ctx, s, fmt.Sprintf(
		`SELECT checksum_algorithm FROM ingot.multipart_sessions WHERE bucket = '%s' AND object_key = '%s'`, bucket, key))
	require.Equal(t, "CRC64NVME", declared, "multipart session checksum_algorithm = %q, want CRC64NVME as declared by the CLI's CreateMultipartUpload", declared)
}

// crc64NVMEBase64 is the S3 x-amz-checksum-crc64nvme encoding of data: the
// CRC-64/NVME (reflected polynomial 0x9a6c9329ac4bc9b5) as 8 big-endian
// bytes, base64. hash/crc64 applies the algorithm's all-ones initial value
// and final XOR itself, so Checksum over the reflected table is the complete
// CRC-64/NVME: Checksum("123456789") is the spec's check value
// 0xae8b14860a799888.
func crc64NVMEBase64(data []byte) string {
	sum := crc64.Checksum(data, crc64.MakeTable(0x9a6c_9329_ac4b_c9b5))
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], sum)
	return base64.StdEncoding.EncodeToString(b[:])
}

// fileFromContainer copies one file out of a (possibly exited) container.
func fileFromContainer(t *testing.T, ctx context.Context, c testcontainers.Container, path string) []byte {
	t.Helper()
	rc, err := c.CopyFileFromContainer(ctx, path)
	require.NoError(t, err, "copy %s from container", path)
	defer rc.Close()
	b, err := io.ReadAll(rc)
	require.NoError(t, err, "read %s from container", path)
	return b
}
