package api

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	foundryconfig "github.com/helixdb/helix-foundry/backend/config"
	"github.com/helixdb/helix-foundry/backend/connector"
	foundryplan "github.com/helixdb/helix-foundry/backend/plan"
)

func (s *Service) workspacePlan(ctx context.Context, workspaceID string) (*foundryplan.Plan, error) {
	if s.deps.Plans == nil {
		return s.foundryCatalog().Free(), nil
	}
	current, err := s.deps.Plans.Status(ctx, workspaceID)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "read foundry plan: %v", err)
	}
	return current.Plan, nil
}

func (s *Service) requireKind(ctx context.Context, workspaceID string, kind connector.Kind) error {
	var err error
	if s.deps.Plans == nil {
		if !s.foundryCatalog().Free().Includes(kind.Name()) {
			err = &foundryplan.PlanRequiredError{Kind: kind.Name(), Plan: s.foundryCatalog().LowestWith(kind.Name())}
		}
	} else {
		err = s.deps.Plans.RequireKind(ctx, workspaceID, kind.Name())
	}
	var required *foundryplan.PlanRequiredError
	switch {
	case errors.As(err, &required):
		name := "a plan this installation does not sell"
		if required.Plan != nil {
			name = "Foundry " + required.Plan.DisplayName
		}
		return billingPrecondition(workspaceID, "FOUNDRY_PRO_REQUIRED", fmt.Sprintf("%s connectors need %s", kind.DisplayName(), name))
	case err != nil:
		return status.Errorf(codes.Unavailable, "read foundry plan: %v", err)
	}
	return nil
}

func (s *Service) foundryCatalog() *foundryplan.Catalog {
	if s.deps.Catalog != nil {
		return s.deps.Catalog
	}
	c, err := foundryplan.NewCatalog(foundryconfig.DefaultPlans(), nil)
	if err != nil {
		panic(err) // the default catalog is valid by construction
	}
	return c
}
