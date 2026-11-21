package auth

import (
	"context"

	authpb "github.com/RaiyanKhan19-41453-3/pipeforge-media-pipeline/gen/auth"
)

type GRPCServer struct {
	authpb.UnimplementedAuthServiceServer
	svc *Service
}

func NewGRPCServer(svc *Service) *GRPCServer { return &GRPCServer{svc: svc} }

func (g *GRPCServer) VerifyKey(ctx context.Context, req *authpb.VerifyKeyRequest) (*authpb.VerifyKeyResponse, error) {
	tenantID, ok, err := g.svc.Verify(ctx, req.GetKey())
	if err != nil {
		return nil, err
	}
	return &authpb.VerifyKeyResponse{Valid: ok, TenantId: tenantID}, nil
}

func (g *GRPCServer) CreateTenant(ctx context.Context, req *authpb.CreateTenantRequest) (*authpb.Tenant, error) {
	id, err := g.svc.CreateTenant(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	return &authpb.Tenant{Id: id, Name: req.GetName()}, nil
}

func (g *GRPCServer) CreateAPIKey(ctx context.Context, req *authpb.CreateAPIKeyRequest) (*authpb.CreateAPIKeyResponse, error) {
	id, key, err := g.svc.CreateAPIKey(ctx, req.GetTenantId(), req.GetName())
	if err != nil {
		return nil, err
	}
	return &authpb.CreateAPIKeyResponse{Id: id, Key: key}, nil
}

func (g *GRPCServer) RevokeAPIKey(ctx context.Context, req *authpb.RevokeAPIKeyRequest) (*authpb.RevokeAPIKeyResponse, error) {
	if err := g.svc.RevokeAPIKey(ctx, req.GetId()); err != nil {
		return nil, err
	}
	return &authpb.RevokeAPIKeyResponse{Ok: true}, nil
}
