package local

import (
	directoryv1 "github.com/helixdb/helix-foundry/backend/pb/gen/go/helix/foundry/directory/v1"
)

// check is what the front end checks of a call's request before its handler
// runs, as a hosted front end's authorization does.
type check uint8

const (
	// checkHandler leaves every check to the handler: the directory's
	// methods, whose handlers read the rows they are of.
	checkHandler check = iota
	// checkWorkspace: request.workspace_id names a workspace of the owner.
	checkWorkspace
	// checkTenant: request.tenant_id is a live database of
	// request.workspace_id, as an ontology is created on.
	checkTenant
	// checkOntology: request.ontology_id is a live ontology of
	// request.workspace_id, for a call that reads or writes its database.
	checkOntology
)

// healthMethods are served to anyone: they say only whether the install is
// up.
var healthMethods = map[string]bool{
	"/grpc.health.v1.Health/Check": true,
	"/grpc.health.v1.Health/Watch": true,
}

// foundry is the full name of a FoundryService method.
func foundry(name string) string { return "/helix.foundry.v1.FoundryService/" + name }

// methods are the methods a standalone install serves, with what is checked
// of each: the directory, and what the Foundry site and the agents' tools
// (package integration) call of Foundry's API.
// The rest need what an install has not, so they are refused before a
// handler runs (unsupported); a test holds every method of every service to
// being listed here or refused for a reason. It fails closed: a new method is
// refused until it is listed.
var methods = map[string]check{
	directoryv1.DirectoryService_Whoami_FullMethodName:         checkHandler,
	directoryv1.DirectoryService_ListWorkspaces_FullMethodName: checkHandler,
	directoryv1.DirectoryService_GetWorkspace_FullMethodName:   checkHandler,
	foundry("ListConnectorKinds"):                              checkWorkspace,
	foundry("TestConnector"):                                   checkWorkspace,
	foundry("ListConnectors"):                                  checkWorkspace,
	foundry("CreateConnector"):                                 checkWorkspace,
	foundry("GetConnector"):                                    checkWorkspace,
	foundry("SyncConnector"):                                   checkWorkspace,
	foundry("ListConnectorSyncs"):                              checkWorkspace,
	foundry("GetConnectorSync"):                                checkWorkspace,
}
