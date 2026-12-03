package ha_test

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/netbirdio/netbird/encryption"
	"github.com/netbirdio/netbird/shared/management/client/rest"
	"github.com/netbirdio/netbird/shared/management/http/api"
	mgmt "github.com/netbirdio/netbird/shared/management/proto"
)

func TestJobsAcrossManagementPods(t *testing.T) {
	if os.Getenv("NB_HA_STAGE") != "active" {
		t.Skip("two Management pods are required")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	raw, err := os.ReadFile(config(t, "NB_HA_FIXTURE"))
	require.NoError(t, err)
	var f fixture
	require.NoError(t, json.Unmarshal(raw, &f))
	a, b := config(t, "NB_HA_MANAGEMENT_A"), config(t, "NB_HA_MANAGEMENT_B")
	apiA := rest.New("http://"+a, f.PAT)
	mgmtB := mgmt.NewManagementServiceClient(conn(t, b))
	key := newPeerKey(t)
	hostname := "ha-job-" + uuid.NewString()
	require.NoError(t, enroll(ctx, mgmtB, key, hostname, f.SetupKey))
	peerID, _, _ := strings.Cut(peerIdentity(t, ctx, apiA, hostname), "/")
	serverKey, err := publicKey(ctx, mgmtB)
	require.NoError(t, err)
	open := func(endpoint string) mgmt.ManagementService_JobClient {
		st, err := mgmt.NewManagementServiceClient(conn(t, endpoint)).Job(ctx)
		require.NoError(t, err)
		hello, err := encryption.EncryptMessage(serverKey, key, &mgmt.JobRequest{ID: []byte("hello")})
		require.NoError(t, err)
		require.NoError(t, st.Send(&mgmt.EncryptedMessage{WgPubKey: key.PublicKey().String(), Body: hello}))
		_, err = st.Header()
		require.NoError(t, err, "Management must accept the authenticated stream before the REST request")
		return st
	}
	recv := func(st mgmt.ManagementService_JobClient, id string) {
		msg, err := st.Recv()
		require.NoError(t, err)
		var job mgmt.JobRequest
		require.NoError(t, encryption.DecryptMessage(serverKey, key, msg.Body, &job))
		require.Equal(t, id, string(job.ID), "the stream owner must receive the REST job ID")
		require.EqualValues(t, 3, job.GetBundle().GetLogFileCount(), "the workload must survive dispatch")
	}
	response := func(id, result string) *mgmt.EncryptedMessage {
		body, err := encryption.EncryptMessage(serverKey, key, &mgmt.JobResponse{ID: []byte(id), Status: mgmt.JobStatus_succeeded, WorkloadResults: &mgmt.JobResponse_Bundle{Bundle: &mgmt.BundleResult{UploadKey: result}}})
		require.NoError(t, err)
		return &mgmt.EncryptedMessage{WgPubKey: key.PublicKey().String(), Body: body}
	}
	var req api.JobRequest
	require.NoError(t, req.Workload.FromBundleWorkloadRequest(api.BundleWorkloadRequest{Type: api.WorkloadTypeBundle, Parameters: api.BundleParameters{LogFileCount: 3, Anonymize: true}}))
	stB := open(b)
	jobsA := apiA.Peers.Jobs(peerID)
	first, err := jobsA.Create(ctx, req)
	require.NoError(t, err)
	recv(stB, first.Id)
	jobsB := rest.New("http://"+b, f.PAT).Peers.Jobs(peerID)
	_, err = jobsB.Create(ctx, req)
	require.ErrorContains(t, err, "pending job", "only one Management may reserve a peer's job slot")
	stA := open(a)
	second, err := jobsB.Create(ctx, req)
	require.NoError(t, err)
	recv(stA, second.Id)
	// The old stream can still be draining while the peer connects to A.
	_ = stB.Send(response(second.Id, "stale-result"))
	_ = stB.Send(response(first.Id, "stale-result"))
	require.NoError(t, stA.Send(response(second.Id, "test-result")))
	require.Eventually(t, func() bool {
		j, err := jobsB.Get(ctx, second.Id)
		if err != nil || j.Status != "succeeded" {
			return false
		}
		got, err := j.Workload.AsBundleWorkloadResponse()
		return err == nil && got.Result.UploadKey != nil && *got.Result.UploadKey == "test-result"
	}, 4*time.Second, 50*time.Millisecond, "peer result must be visible through the other replica")
	stale, err := jobsA.Get(ctx, first.Id)
	require.NoError(t, err)
	require.EqualValues(t, "failed", stale.Status, "a stale response must not complete the replaced stream's job")
}
