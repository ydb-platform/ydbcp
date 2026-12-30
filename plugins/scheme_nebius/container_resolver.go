package main

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc/metadata"

	pb "ydbcp/plugins/scheme_nebius/proto"
)

func (p *schemeProviderNebius) GetDatabaseContainerID(ctx context.Context, databaseName string) (string, error) {
	if databaseName == "" {
		return "", fmt.Errorf("scheme: database name is required")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	token, err := p.creds.Token(ctx)
	if err != nil {
		return "", fmt.Errorf("scheme: get storage token: %w", err)
	}
	// Scope authorization to the database being described on the storage endpoint.
	md, ok := metadata.FromOutgoingContext(ctx)
	if !ok {
		md = metadata.MD{}
	}
	md.Set("x-ydb-database", databaseName)
	md.Set("x-ydb-auth-ticket", token)
	ctx = metadata.NewOutgoingContext(ctx, md)
	resp, err := pb.NewTGRpcServerClient(p.conn).SchemeDescribe(ctx, &pb.TSchemeDescribe{Path: databaseName})
	if err != nil {
		return "", fmt.Errorf("scheme: SchemeDescribe: %w", err)
	}
	const messageBusOK = 1
	if resp.Status != messageBusOK {
		return "", fmt.Errorf("scheme: SchemeDescribe status %d: %s", resp.Status, resp.ErrorReason)
	}
	for _, attr := range resp.GetPathDescription().GetUserAttributes() {
		if attr.Key == "container_id" && attr.Value != "" {
			return attr.Value, nil
		}
	}
	return "", fmt.Errorf("scheme: missing container_id for %q", databaseName)
}
