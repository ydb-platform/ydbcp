package main

import (
	"context"
	"testing"

	pb "ydbcp/plugins/scheme_nebius/proto"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-sdk/v3/credentials"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestGetDatabaseContainerID(t *testing.T) {
	// Decode one independent YDB response to verify the field numbers in scheme.proto.
	const wire = "\x08\x01\xc2\x25\x18\x82\x01\x15\x0a\x0ccontainer_id\x12\x05abc12"
	success := &pb.TResponse{}
	require.NoError(t, proto.Unmarshal([]byte(wire), success))
	missing := &pb.TResponse{Status: 1, PathDescription: &pb.TPathDescription{
		UserAttributes: []*pb.TUserAttribute{{Key: "folder_id", Value: "other"}, {Key: "container_id"}},
	}}
	for _, tc := range []struct {
		name      string
		response  *pb.TResponse
		wantError string
	}{
		{"success", success, ""},
		{"missing container", missing, "missing container_id"},
		{"message bus error", &pb.TResponse{Status: 128}, "status 128"},
		{"rpc error", nil, "PermissionDenied"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			intercept := func(ctx context.Context, method string, req, reply any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption) error {
				require.Equal(t, "/NKikimrClient.TGRpcServer/SchemeDescribe", method)
				require.Equal(t, "/Root/db", req.(*pb.TSchemeDescribe).GetPath())
				md, _ := metadata.FromOutgoingContext(ctx)
				require.Equal(t, []string{"/Root/db"}, md.Get("x-ydb-database"))
				require.Equal(t, []string{"test-token"}, md.Get("x-ydb-auth-ticket"))
				if tc.response == nil {
					return status.Error(codes.PermissionDenied, "denied")
				}
				proto.Merge(reply.(*pb.TResponse), tc.response)
				return nil
			}
			conn, err := grpc.NewClient("passthrough:///storage",
				grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithUnaryInterceptor(intercept))
			require.NoError(t, err)
			defer conn.Close()
			p := schemeProviderNebius{conn: conn, creds: credentials.NewAccessTokenCredentials("test-token")}
			id, err := p.GetDatabaseContainerID(context.Background(), "/Root/db")
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				require.Empty(t, id)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "abc12", id)
		})
	}
}
