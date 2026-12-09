package server

import (
	"testing"
	"ydbcp/internal/config"

	"github.com/stretchr/testify/require"
	pb "github.com/ydb-platform/ydbcp/pkg/proto/ydbcp/v1alpha1"
)

func TestProtoPackageAlias(t *testing.T) {
	const aliasPackage = "example.test.v42"
	for _, pkg := range []string{"", aliasPackage} {
		t.Run("alias="+pkg, func(t *testing.T) {
			srv, err := NewServer(&config.GRPCServerConfig{ProtoPackageAlias: pkg}, nil)
			require.NoError(t, err)
			pb.RegisterBackupServiceServer(srv.GRPCServer(), pb.UnimplementedBackupServiceServer{})

			const original = "ydbcp.v1alpha1.BackupService"
			services := srv.server.GetServiceInfo()
			require.Contains(t, services, original)
			alias, registered := services[aliasPackage+".BackupService"]
			require.Equal(t, pkg != "", registered)
			if registered {
				require.ElementsMatch(t, services[original].Methods, alias.Methods)
			}
		})
	}
}
