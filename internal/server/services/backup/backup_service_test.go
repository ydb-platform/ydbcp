package backup

import (
	"context"
	"errors"
	"testing"

	"ydbcp/internal/audit"
	"ydbcp/internal/auth"
	"ydbcp/internal/config"
	"ydbcp/internal/connectors/client"
	"ydbcp/internal/connectors/db"
	"ydbcp/internal/metrics"
	"ydbcp/internal/scheme"
	"ydbcp/internal/server/grpcinfo"
	"ydbcp/internal/types"
	ap "ydbcp/pkg/plugins/auth"
	sp "ydbcp/pkg/plugins/scheme"

	"github.com/stretchr/testify/require"
	pb "github.com/ydb-platform/ydbcp/pkg/proto/ydbcp/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type restoreScheme struct {
	sp.SchemeProvider
	err error
}

func (m *restoreScheme) GetDatabaseContainerID(_ context.Context, database string) (string, error) {
	if database != "/test/target" {
		return "", errors.New("unexpected database")
	}
	return "destination", m.err
}

type restoreAuth struct {
	ap.AuthProvider
	checks []ap.AuthorizeCheck
}

func (a *restoreAuth) Authorize(_ context.Context, _ string, checks ...ap.AuthorizeCheck) ([]ap.AuthorizeResult, string, error) {
	a.checks = append(a.checks, checks...)
	return []ap.AuthorizeResult{{Code: ap.AuthCodeSuccess}}, "user", nil
}

func TestMakeRestoreContainerID(t *testing.T) {
	previous := metrics.GlobalMetricsRegistry
	metrics.InitializeMockMetricsRegistry()
	t.Cleanup(func() { metrics.GlobalMetricsRegistry = previous })
	dummy, err := scheme.NewDummySchemeProvider(context.Background())
	require.NoError(t, err)
	const id = "7ccca65c-9a5e-42f3-b17c-d581763c6cb9"
	restore := ap.AuthorizeCheck{Permission: auth.PermissionBackupRestore, ContainerID: "destination"}
	read := ap.AuthorizeCheck{Permission: auth.PermissionBackupGet, ContainerID: "source"}
	for _, tc := range []struct {
		name            string
		backupContainer string
		provider        sp.SchemeProvider
		wantContainerID string
		checks          []ap.AuthorizeCheck
	}{
		{"different containers", "source", &restoreScheme{}, "destination", []ap.AuthorizeCheck{restore, read}},
		{"same container despite request", "destination", &restoreScheme{}, "destination", []ap.AuthorizeCheck{restore}},
		{"dummy uses request", "source", dummy, "requested", []ap.AuthorizeCheck{
			{Permission: auth.PermissionBackupRestore, ContainerID: "requested"}, read,
		}},
		{"scheme error", "source", &restoreScheme{err: errors.New("lookup failed")}, "", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := grpcinfo.SetRequestID(context.Background(), t.Name())
			defer audit.ClearAuditFieldsForRequest(t.Name())
			recorder := &restoreAuth{}
			driver := db.NewMockDBConnector(db.WithBackups(map[string]types.Backup{
				id: {ID: id, ContainerID: tc.backupContainer, Status: types.BackupStateAvailable, S3PathPrefix: "backup"},
			}))
			s := BackupService{
				driver:                 driver,
				clientConn:             client.NewMockClientConnector(),
				s3:                     config.S3Config{IsMock: true},
				allowedEndpointDomains: []string{"db.test"},
				auth:                   recorder,
				scheme:                 tc.provider,
			}
			req := &pb.MakeRestoreRequest{
				BackupId: id, ContainerId: "requested", DatabaseName: "/test/target", DatabaseEndpoint: "grpcs://db.test:2135",
			}
			op, err := s.MakeRestore(ctx, req)
			require.Equal(t, tc.checks, recorder.checks)
			if tc.wantContainerID == "" {
				require.Equal(t, codes.Internal, status.Code(err))
				require.Nil(t, op)
				return
			}
			require.NoError(t, err)
			fields := audit.GetAuditFieldsForRequest(t.Name())
			require.Equal(t, req.DatabaseName, fields.Database)
			require.Equal(t, tc.wantContainerID, fields.ContainerID)
			require.Equal(t, tc.wantContainerID, op.GetContainerId())
			saved, err := driver.GetOperation(ctx, op.GetId())
			require.NoError(t, err)
			require.Equal(t, tc.wantContainerID, saved.GetContainerID())
		})
	}
}
