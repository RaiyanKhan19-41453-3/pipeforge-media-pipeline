// Package authclient is the gRPC client the gateway uses to verify API keys.
package authclient

import (
	"context"
	"fmt"

	authpb "github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/gen/auth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Client struct {
	conn *grpc.ClientConn
	c    authpb.AuthServiceClient
}

func New(addr string) (*Client, error) {
	// grpc.NewClient is non-blocking; the first RPC fails fast if auth-svc is down.
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("auth grpc dial: %w", err)
	}
	return &Client{conn: conn, c: authpb.NewAuthServiceClient(conn)}, nil
}

// Verify returns the tenant id when the key is valid.
func (c *Client) Verify(ctx context.Context, key string) (string, bool, error) {
	resp, err := c.c.VerifyKey(ctx, &authpb.VerifyKeyRequest{Key: key})
	if err != nil {
		return "", false, err
	}
	return resp.GetTenantId(), resp.GetValid(), nil
}

func (c *Client) Close() error { return c.conn.Close() }
