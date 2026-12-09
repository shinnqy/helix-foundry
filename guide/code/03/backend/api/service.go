package api

import (
	"errors"

	"google.golang.org/grpc"

	"github.com/helixdb/helix-foundry/backend/config"
	"github.com/helixdb/helix-foundry/backend/connector"
	foundryv1 "github.com/helixdb/helix-foundry/backend/pb/gen/go/helix/foundry/v1"
	"github.com/helixdb/helix-foundry/backend/pkg/secretbox"
	foundryplan "github.com/helixdb/helix-foundry/backend/plan"
	"github.com/helixdb/helix-foundry/backend/ports"
	foundrystore "github.com/helixdb/helix-foundry/backend/store"
)

type Service struct {
	foundryv1.UnimplementedFoundryServiceServer
	deps *runtimeDeps
}

type runtimeDeps struct {
	Cfg              *config.Config
	DB               foundrystore.Store
	Plans            ports.Plans
	Catalog          *foundryplan.Catalog
	ConnectorCatalog *connector.Catalog
	ConnectorKeys    *secretbox.Keyring
}

func New(d Deps) (*Service, error) {
	if d.DB == nil || d.Cfg == nil {
		return nil, errors.New("api: store and configuration are required")
	}
	keys, err := connector.NewKeyring(d.Cfg.Foundry.Connectors)
	if err != nil {
		return nil, err
	}
	plans, err := foundryplan.NewCatalog(d.Cfg.Billing.Plans, connector.KindNames())
	if err != nil {
		return nil, err
	}
	deps := &runtimeDeps{Cfg: d.Cfg, DB: d.DB, Plans: d.Plans, Catalog: plans, ConnectorKeys: keys}
	if keys != nil {
		deps.ConnectorCatalog = connector.NewCatalog(connector.Guard{
			AllowPrivate: d.Cfg.Foundry.Connectors.AllowPrivateHosts,
		})
	}
	return &Service{deps: deps}, nil
}

func (s *Service) Register(srv *grpc.Server) {
	srv.RegisterService(guarded(&foundryv1.FoundryService_ServiceDesc, s.authorize), s)
}
