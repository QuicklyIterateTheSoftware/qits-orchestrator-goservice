package contracts_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pact-foundation/pact-go/v2/consumer"
	"github.com/pact-foundation/pact-go/v2/matchers"
	"github.com/pact-foundation/pact-go/v2/models"
	"github.com/pact-foundation/pact-go/v2/provider"
	"gopkg.in/yaml.v3"

	artifactsgoldenmasters "qits.wohlben.eu/qits-artifacts-goservice-golden-masters"
	certificatesgoldenmasters "qits.wohlben.eu/qits-certificates-golden-masters"
	deploymentsgoldenmasters "qits.wohlben.eu/qits-deployments-goservice-golden-masters"
	eventsgoldenmasters "qits.wohlben.eu/qits-events-golden-masters"
	"qits.wohlben.eu/qits-eventstream-golib"
	githostgoldenmasters "qits.wohlben.eu/qits-githost-golden-masters"
	idpgoldenmasters "qits.wohlben.eu/qits-idp-golden-masters"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/contracts"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
	maintenancegoldenmasters "qits.wohlben.eu/qits-maintenance-golden-masters"
	projectsgoldenmasters "qits.wohlben.eu/qits-projects-goservice-golden-masters"
	systemgoldenmasters "qits.wohlben.eu/qits-system-golden-masters"
	togglesgoldenmasters "qits.wohlben.eu/qits-toggles-golden-masters"
	workspacesgoldenmasters "qits.wohlben.eu/qits-workspaces-golden-masters"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/bus"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/config"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/contracts/foreign/nodescontrol"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/peer"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/sbomcheck"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/scan"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/server"
	"qits.wohlben.eu/qits-orchestrator-goservice/internal/testkit"
)

const consumerName = "qits-orchestrator-goservice"
const peerCallSite = "internal/peer.HTTPClient.once"

func TestMain(m *testing.M) {
	contracts.RoleFindingsFail = true
	testkit.Main(m)
}

func start(t *testing.T) (*testkit.Env, *providerStates, func(*http.Request)) {
	env := testkit.Start(t)
	bearer := env.Idp.Mint(t, "operator", "qits:admin", "qits:system")
	prepare := func(r *http.Request) {
		r.Header.Set("Authorization", "Bearer "+bearer)
	}
	return env, &providerStates{t: t, env: env}, prepare
}

// TestOpenAPI verifies every operation in docs/openapi.yml is routed by server.Register
// and every routed HTTP-method pattern is documented.
func TestOpenAPI(t *testing.T) {
	contracts.CheckOpenAPI(t, contracts.OpenAPIOptions{
		Register: func(mux contracts.Mux) {
			server.Register(mux, server.Deps{})
		},
	})
}

// TestGoldenMasters replays all provider states and recorded operations
// in golden-masters/index.json against the PostgreSQL-backed Go service.
func TestGoldenMasters(t *testing.T) {
	env, s, prepare := start(t)
	t.Cleanup(s.drain)
	contracts.CheckGoldenMasters(t, contracts.GoldenOptions{
		BaseURL:   env.URL,
		Prepare:   prepare,
		Published: env.DrainPublished,
		Setup:     s.setUp,
	})
}

// setUp empties the service and brings it into one state of the golden masters.
func (s *providerStates) setUp(t *testing.T, state string) map[string]any {
	setup, ok := s.handlers()[state]
	if !ok {
		t.Fatalf("no provider state %q", state)
	}
	s.t = t
	s.drain()
	s.env.Reset(t)
	return setup()
}

// TestRoles holds the roles docs/openapi.yml names to the running service.
func TestRoles(t *testing.T) {
	env, s, _ := start(t)
	t.Cleanup(s.drain)
	contracts.CheckRoles(t, contracts.RolesOptions{
		Golden: contracts.GoldenOptions{BaseURL: env.URL, Setup: s.setUp},
		Authorization: func(t *testing.T, roles ...string) string {
			return "Bearer " + env.Idp.Mint(t, "caller", roles...)
		},
	})
}

// TestConsumerPacts verifies every deployed and rollback consumer pact published
// against contracts.provider and contracts.former-providers in release.yml.
func TestConsumerPacts(t *testing.T) {
	providers := pactProviders(t)
	dirs := make(map[string]string)
	total := 0
	for _, name := range providers {
		dir := os.Getenv(contracts.DeployedPactsDirEnv)
		if dir == "" {
			dir = contracts.FetchDeployedPacts(t, name)
		}
		files, err := contracts.FindPacts(name, nil, dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(files) == 0 {
			t.Logf("no deployed consumer has a pact for %s", name)
			continue
		}
		dirs[name] = dir
		total += len(files)
	}
	if total == 0 {
		t.Fatalf("no deployed consumer has a pact for any of %v, so nothing is verified", providers)
	}

	env, s, prepare := start(t)
	t.Cleanup(s.drain)
	handlers := models.StateHandlers{}
	for stateName, setup := range s.handlers() {
		setup := setup
		handlers[stateName] = func(setUp bool, _ models.ProviderState) (models.ProviderStateResponse, error) {
			if !setUp {
				s.drain()
				return nil, nil
			}
			s.t = t
			s.drain()
			env.Reset(t)
			return models.ProviderStateResponse(setup()), nil
		}
	}

	for _, name := range providers {
		dir, ok := dirs[name]
		if !ok {
			continue
		}
		t.Run(name, func(t *testing.T) {
			contracts.Verify(t, contracts.Options{
				Provider:         name,
				DeployedPactsDir: dir,
				Required:         true,
				Request: provider.VerifyRequest{
					ProviderBaseURL: env.URL,
					StateHandlers:   handlers,
					RequestFilter: func(next http.Handler) http.Handler {
						return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
							if r.Header.Get("Authorization") == "" {
								prepare(r)
							}
							next.ServeHTTP(w, r)
						})
					},
				},
			})
		})
	}
}

func pactProviders(t *testing.T) []string {
	t.Helper()
	root := contracts.RepositoryRoot(".")
	raw, err := os.ReadFile(filepath.Join(root, ".config", "qits", "release.yml"))
	if err != nil {
		t.Fatal(err)
	}
	var rel struct {
		Contracts struct {
			Provider        string   `yaml:"provider"`
			FormerProviders []string `yaml:"former-providers"`
		} `yaml:"contracts"`
	}
	if err := yaml.Unmarshal(raw, &rel); err != nil {
		t.Fatal(err)
	}
	out := []string{rel.Contracts.Provider}
	out = append(out, rel.Contracts.FormerProviders...)
	return out
}

// --- Outbound consumer pacts across all 13 peers ------------------------------------------------

func ownPacts(t *testing.T) []contracts.ConsumerPact {
	t.Helper()
	nightlyGc := contracts.OnSchedule("GcSchedule.onSchedule")
	nightlyScan := contracts.OnSchedule("ScanSchedule.onSchedule")
	nightlySbom := contracts.OnSchedule("SbomCheckSchedule.onSchedule")

	systemGM := contracts.MustReadGoldenMasters(t, systemgoldenmasters.FS, "qits-system-goservice")
	artifactsGM := contracts.MustReadGoldenMasters(t, artifactsgoldenmasters.FS, "qits-artifacts-goservice")
	deploymentsGM := contracts.MustReadGoldenMasters(t, deploymentsgoldenmasters.FS, "qits-deployments-goservice")
	maintenanceGM := contracts.MustReadGoldenMasters(t, maintenancegoldenmasters.FS, "qits-maintenance-service")
	workspacesGM := contracts.MustReadGoldenMasters(t, workspacesgoldenmasters.FS, "qits-workspaces-goservice")
	projectsGM := contracts.MustReadGoldenMasters(t, projectsgoldenmasters.FS, "qits-projects-goservice")
	githostGM := contracts.MustReadGoldenMasters(t, githostgoldenmasters.FS, "qits-githost-goservice")
	idpGM := contracts.MustReadGoldenMasters(t, idpgoldenmasters.FS, "qits-idp-service")
	nodesGM := contracts.MustReadGoldenMasters(t, nodescontrol.FS, "nodes-control-goservice")
	togglesGM := contracts.MustReadGoldenMasters(t, togglesgoldenmasters.FS, "qits-toggles-service")

	// 1. qits-system-goservice: the host steps list the targets, then ask each connected one
	// (qits-4263). Each per-target row drives the real step, its target list answered by a fake
	// naming the state's target, so the request is the body the step builds.
	systemPact := systemGM.Pact(t, consumerName, nil,
		contracts.GoldenRow{
			Trigger:     nightlyGc,
			State:       "a connected target with leases",
			OperationID: "listTargets",
			Client:      peerCallSite,
			Consumes:    []string{"[].id", "[].name", "[].connected", "[].hostCleanup"},
			AnyLength:   []string{"$"},
			Call: func(ctx context.Context, base string, _ contracts.Operation) error {
				return listHostTargets(ctx, base)
			},
		},
		hostStepRow(nightlyGc, gc.StepUsageBefore, "targetDiskUsage", nil,
			[]string{"types[].Type", "types[].Size", "types[].Reclaimable"},
			[]string{"types"}, nil),
		hostStepRow(nightlyGc, gc.StepContainersBuildCache, "gcTargetBuildCache",
			[]byte(`{"dryRun":true,"keepImages":["node:24-alpine","qits/workspace-base:2026.1001.1"]}`),
			[]string{"host.reclaimedBytes", "builders[].reclaimedBytes", "scope"},
			nil, arrangeBuildImagePins),
	)

	// 2. qits-artifacts-goservice
	// The gc sends the images of the nodes too (qits-5958); a qits-artifacts from before ignores them.
	withNodes := func(row contracts.GoldenRow) contracts.GoldenRow {
		op, err := artifactsGM.Operation(row.State, row.OperationID)
		if err != nil {
			t.Fatal(err)
		}
		row.Body = changedPins(t, op.Body, func(pins map[string]any) { pins["nodeImages"] = sentNodeImages })
		row.BodyType = "application/json"
		call := row.Call
		row.Call = func(ctx context.Context, base string, op contracts.Operation) error {
			op.Body = row.Body
			return call(ctx, base, op)
		}
		return row
	}
	artifactsPact := artifactsGM.Pact(t, consumerName, nil,
		gcStepRow(nightlyGc, peer.TargetArtifacts, gc.StepArtifactsUsageBefore,
			"a registry store with content", "getStoreSummary", "",
			[]string{"diskTotalBytes", "ociUnionBytes", "docsBytes", "sbomBytes"},
			nil, nil, nil),
		withNodes(gcStepRow(nightlyGc, peer.TargetArtifacts, gc.StepArtifactsPlan,
			"a registry with unpinned identities", "planGcWithSuppliedPins", "",
			[]string{"summary.identitiesCondemned", "summary.reclaimable", "summary.reclaimableBytes", "summary.executable"},
			nil, nil, arrangePinsFromBody)),
		withNodes(gcStepRow(nightlyGc, peer.TargetArtifacts, gc.StepArtifactsSweep,
			"a registry with unpinned identities", "sweepGc", "",
			[]string{"sweep.blobsUnlinked", "sweep.bytesReclaimed"},
			nil, nil, arrangePinsFromBody)),
		withNodes(gcStepRowWithStatus(nightlyGc, peer.TargetArtifacts, gc.StepArtifactsSweep,
			"a registry handed a pin it cannot file", "sweepGc", "",
			[]string{"aborted"},
			nil, nil, arrangePinsFromBody, process.StatusFailed)),
		gcStepRow(nightlyGc, peer.TargetArtifacts, gc.StepMirrorSweep,
			"a mirror holding a pinned and an unpinned tag", "sweepMirrorGc", "",
			[]string{
				"dryRun", "pins.supplied", "pins.images",
				"types[].type", "types[].condemned", "types[].deleted", "types[].kept",
				"types[].pinned", "types[].errors[]",
				"blobs.reclaimable", "blobs.reclaimableBytes", "blobs.unlinked", "blobs.reclaimedBytes",
			},
			[]string{"types"}, nil, arrangeMirrorPinsFromBody),
		withNodes(contracts.GoldenRow{
			Trigger:     contracts.OnOperation("listArtifactsCleanupRepositories"),
			State:       "a repository with unpinned identities",
			OperationID: "planGcRepositoriesWithSuppliedPins",
			Client:      peerCallSite,
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				return callArtifactsCleanup(ctx, base, op)
			},
		}),
	)

	// 3. qits-deployments-service
	deploymentsPact := deploymentsGM.Pact(t, consumerName, nil,
		gcStepRow(nightlyGc, peer.TargetDeployments, gc.StepPinsDeployments,
			"an application serving with a rollback version", "listPins", "",
			[]string{"pins[].applicationName", "pins[].shas"},
			[]string{"pins[].shas"}, nil, nil),
		gcStepRow(nightlyGc, peer.TargetDeployments, gc.StepClaimsIdpClients,
			"an application holding a service client", "listIdpClientClaims", "",
			[]string{"claims[].clientId", "claims[].applicationName"},
			nil, nil, nil),
	)

	// 4. qits-maintenance-service (gc + scan + sbom-check)
	maintenancePact := maintenanceGM.Pact(t, consumerName, nil,
		gcStepRow(nightlyGc, peer.TargetMaintenance, gc.StepPinsDependencies,
			"manifests that pin artifacts", "listDependencyPins", "",
			[]string{"pins[]", "repositories[]"},
			nil, nil, nil),
		gcStepRow(nightlyGc, peer.TargetMaintenance, gc.StepPinsMirrorImages,
			"manifests that pin artifacts", "listImagePins", "",
			[]string{"[]"},
			[]string{"$"}, nil, nil),
		contracts.GoldenRow{
			Trigger:     nightlyScan,
			State:       "a catalogue-wide scan",
			OperationID: "requestScan",
			Client:      peerCallSite,
			Consumes:    []string{"id"},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				return runScanStep(ctx, base, scan.InternalRequest, op)
			},
		},
		contracts.GoldenRow{
			Trigger:     nightlyScan,
			State:       "a finished scan",
			OperationID: "getScan",
			Client:      peerCallSite,
			Consumes:    []string{"scope", "status"},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				return runScanStep(ctx, base, scan.InternalFollow, op)
			},
		},
		contracts.GoldenRow{
			Trigger:     nightlySbom,
			State:       "a stored SBOM check report",
			OperationID: "runSbomCheck",
			Client:      peerCallSite,
			Consumes:    []string{"filed", "entries[]", "warnings[]", "tickets[]"},
			AnyLength:   []string{"entries"},
			Call: func(ctx context.Context, base string, op contracts.Operation) error {
				return runSbomCheckStep(ctx, base)
			},
		},
	)

	// 5. qits-workspaces-goservice
	branchesSweep := gcStepRow(nightlyGc, peer.TargetWorkspaces, gc.StepBranchesSweep,
		"repositories with merged branches", "sweepBranches", "",
		[]string{"removed[]", "branchesExamined", "repositoriesExamined", "errors[]", "dryRun"},
		nil, nil, arrangeCatalogueFromBody)
	// The recording names its repository by its id; this service names it by project and name (qits-4936).
	branchesSweep.Body = []byte(`{"dryRun":false,"repositories":[{"projectSlug":"` + sweptProject + `","name":"contract-service"}],"keepPrefixes":[]}`)
	branchesSweep.BodyType = "application/json"
	workspacesPact := workspacesGM.Pact(t, consumerName, nil,
		gcStepRow(nightlyGc, peer.TargetWorkspaces, gc.StepPinsWorkspaces,
			"a configured workspace image", "listLaunchPins", "",
			[]string{"pins[]"},
			[]string{"pins"}, nil, nil),
		branchesSweep,
	)

	// 6. qits-projects-goservice
	projectsPact := projectsGM.Pact(t, consumerName, nil,
		gcStepRow(nightlyGc, peer.TargetProjects, gc.StepPinsProjects,
			"an agent launch image in use", "listLaunchPins", "",
			[]string{"pins[]"},
			nil, nil, nil),
	)

	// 7. qits-githost-goservice
	githostPact := githostGM.Pact(t, consumerName, nil,
		gcStepRow(nightlyGc, peer.TargetGithost, gc.StepReposCatalogue,
			"two projects with a repository of the same name", "listRepositoryRecords", "",
			[]string{"repositories[].projectSlug", "repositories[].name", "repositories[].mainBranch"},
			nil, nil, nil),
		gcStepRow(nightlyGc, peer.TargetGithost, gc.StepTagsSweep,
			"a repository with release tags", "collectTags", "",
			[]string{"deleted[].host", "deleted[].twin", "repositories", "errors[]", "dryRun",
				"kept.newest", "kept.pinnedVersion", "kept.gitlink", "kept.inFlight", "kept.young"},
			nil, nil, arrangePinsFromBody),
	)

	// 8. qits-idp-service (service-client GC door; merged with auth library IdpPact below)
	idpGcPact := idpGM.Pact(t, consumerName, nil,
		gcStepRow(nightlyGc, peer.TargetIdp, gc.StepIdpServiceClients,
			"a service client nothing claims, calling with its bearer", "collectServiceClients", "",
			[]string{"dryRun", "removed[].clientId", "kept[]", "keptCounts.claimed", "keptCounts.grace", "keptCounts.caller"},
			nil, map[string]string{"Authorization": "{authorization}"}, arrangeClaimsFromBody),
	)

	// 9. qits-toggles-service
	togglesPact := togglesGM.Pact(t, consumerName, nil,
		gcStepRow(nightlyGc, peer.TargetToggles, gc.StepTogglesRetirement,
			"a toggle no deployed pact has used for three days, asked by a service", "runToggleRetirement", "",
			[]string{"dryRun", "used[]", "filed[].slug", "filed[].ticket", "kept[]", "dropped[]", "failed[]"},
			[]string{"filed"}, map[string]string{"Authorization": "{authorization}"}, nil),
	)

	// 10. nodes-control-goservice, of the project nodes (qits-5791)
	nodesPact := nodesGM.Pact(t, consumerName, nil,
		gcStepRow(nightlyGc, peer.TargetNodes, gc.StepPinsAgentImages,
			"a node whose mirror its agent has, asked by an admin", "listImagePins", "",
			[]string{"pins[].image", "pins[].version", "pins[].targets[].name"},
			[]string{"pins", "pins[].targets"}, map[string]string{"Authorization": "{authorization}"}, nil),
		// The parts of pins.node-images (qits-5958).
		keepsElements(nodesRow(nightlyGc, "nodes, asked by an admin", "listNodes",
			[]string{"[].id", "[].target", "[].joinedAt", "[].lastContactAt", "[].capabilities.docker", "[].capabilities.dockerReportedAt"}, nil,
			func(ctx context.Context, peers peer.Client, _ string) error {
				_, err := gc.ReadPlatformNodes(ctx, peers)
				return err
			})),
		nodesRow(nightlyGc, "nodes, asked by an admin", "listAgentPins",
			[]string{"pins[].image", "pins[].version", "pins[].targets[].name"}, []string{"pins", "pins[].targets"},
			func(ctx context.Context, peers peer.Client, _ string) error {
				_, err := gc.ReadAgentVersions(ctx, peers)
				return err
			}),
		nodesRow(nightlyGc, "nodes, asked by an admin", "getNodeCleanup", []string{"lookedAt", "found"}, nil,
			func(ctx context.Context, peers peer.Client, node string) error {
				got, err := gc.ReadNodeCleanup(ctx, peers, node)
				if err == nil && (got.LookedAt != nil || len(got.Found) != 0) {
					return fmt.Errorf("a node that never looked has %+v", got)
				}
				return err
			}),
		nodesRow(nightlyGc, "a node with unused images, asked by an admin", "getNodeCleanup", []string{"lookedAt", "found[].kind", "found[].id", "found[].name"}, []string{"found"},
			func(ctx context.Context, peers peer.Client, node string) error {
				got, err := gc.ReadNodeCleanup(ctx, peers, node)
				if err == nil && (got.LookedAt == nil || len(got.Found) == 0 || got.Found[0].ID == "" || got.Found[0].Name == "") {
					return fmt.Errorf("a node that looked has %+v", got)
				}
				return err
			}),
		nodesRow(nightlyGc, "a node with managed platform objects, asked by an admin", "listNodeImages",
			[]string{"images[].id", "images[].repository", "images[].tag", "images[].digest"}, []string{"images"},
			func(ctx context.Context, peers peer.Client, node string) error {
				got, err := gc.ReadNodeImages(ctx, peers, node)
				if err == nil && (len(got.Images) == 0 || got.Images[0].Digest == nil || got.Images[0].Repository == "" || got.Images[0].Tag == "") {
					return fmt.Errorf("the images are %+v", got)
				}
				return err
			}),
		keepsElements(gcStepRow(nightlyGc, peer.TargetNodes, gc.StepUsageBefore,
			"the resources of nodes, asked by an agent of the platform", "listNodeResources", "",
			[]string{"[].target", "[].state", "[].ageSeconds", "[].fileSystems[].mountPoint", "[].fileSystems[].sizeBytes", "[].fileSystems[].availableBytes"},
			nil, map[string]string{"Authorization": "{authorization}"}, fromNodesAlone)),
	)

	return contracts.Merge(t,
		contracts.IdpPact(t, idpgoldenmasters.FS, contracts.IdpCalls{
			Discover:          auth.PactDiscover,
			JWKS:              auth.PactJWKS,
			Mint:              auth.PactMint,
			Grant:             auth.PactGrant,
			IntrospectToken:   auth.PactIntrospectToken,
			IntrospectSession: auth.PactIntrospectSession,
		}),
		contracts.CertificatesPact(t, certificatesgoldenmasters.FS, contracts.CertificatesCalls{
			Fetch: tlscert.PactFetch,
		}),
		contracts.EventsPact(t, eventsgoldenmasters.FS, contracts.EventsCalls{
			Publish:  eventstream.PactPublish,
			Body:     eventstream.PactEventBody,
			Newest:   eventstream.PactNewest,
			After:    eventstream.PactAfter,
			PageSize: eventstream.PactPageSize,
			Listeners: []contracts.CatchUpListener{
				{ConsumerID: bus.ConsumerDeploymentActive, Names: []string{bus.EventDeploymentActive}},
				{ConsumerID: bus.ConsumerCertificates, Names: []string{tlscert.EventIssued, tlscert.EventExpiring}},
			},
		}),
		systemPact,
		runnerPinsPact(nightlyGc),
		imagesInUsePact(nightlyGc),
		baselinePinsPact(nightlyGc),
		artifactsPact,
		sentBaselinesPact(t, nightlyGc, artifactsGM),
		sentNodeImagesPact(t, nightlyGc, artifactsGM),
		deploymentsPact,
		maintenancePact,
		workspacesPact,
		projectsPact,
		staleBranchesPact(nightlyGc),
		githostPact,
		idpGcPact,
		togglesPact,
		nodesPact,
		deploymentActivePact(t),
		certificateEventsPact(t),
	)
}

// runnerPinsPact is the gc's runner image pin read (qits-4786). It is written by hand because
// qits-system's published golden masters record no such state yet; contracts.Merge joins it to the
// golden-master rows of the same provider.
func runnerPinsPact(trigger contracts.Trigger) contracts.ConsumerPact {
	row := contracts.Row{
		Trigger:     trigger,
		State:       "targets with runner image pins exist",
		OperationID: "listRunnerImagePins",
		Client:      peerCallSite,
		Exchange: func(i *consumer.V4UnconfiguredInteraction) *consumer.V4InteractionWithResponse {
			return i.WithRequest("GET", "/system/api/pins").WillRespondWith(http.StatusOK, func(b *consumer.V4ResponseBuilder) {
				b.Header("Content-Type", matchers.Regex("application/json", "application/json.*"))
				// A service pin no target follows has "targets":[], so targets has no length:
				// min 0 and no max, which pact-go's array matchers cannot say (they force min 1).
				// "service" is left unbound: a pact has no optional member, and the gc does not read it.
				targets := map[string]any{"pact:matcher:type": "type", "min": 0, "value": []any{matchers.Map{
					"name":   matchers.Like("qits-laptop"),
					"reason": matchers.Like("PINNED"),
				}}}
				b.JSONBody(map[string]any{
					"pins": matchers.EachLike(map[string]any{
						"image":   matchers.Like("qits/qits-system-runner-go"),
						"version": matchers.Like("2026.1222.203357"),
						"targets": targets,
					}, 1),
				})
			})
		},
		Call: func(ctx context.Context, base string) error {
			return runGcStep(ctx, peer.TargetSystem, gc.StepPinsRunnerImages, base, contracts.Operation{}, nil, nil,
				process.StatusSucceeded)
		},
	}
	return contracts.ConsumerPact{Consumer: consumerName, Provider: "qits-system-goservice", Rows: []contracts.Row{row}}
}

// imagesInUsePact is the gc's read of the images in use on the targets (qits-5448), by hand as
// runnerPinsPact. A target that never gave a list has no readAt, so readAt is left unbound.
func imagesInUsePact(trigger contracts.Trigger) contracts.ConsumerPact {
	row := contracts.Row{
		Trigger:     trigger,
		State:       "targets with images in use exist",
		OperationID: "listImagesInUse",
		Client:      peerCallSite,
		Exchange: func(i *consumer.V4UnconfiguredInteraction) *consumer.V4InteractionWithResponse {
			return i.WithRequest("GET", "/system/api/pins/images-in-use").WillRespondWith(http.StatusOK, func(b *consumer.V4ResponseBuilder) {
				b.Header("Content-Type", matchers.Regex("application/json", "application/json.*"))
				b.JSONBody(map[string]any{
					"pins": matchers.EachLike(map[string]any{
						"image":   matchers.Like("qits/workspace"),
						"version": matchers.Like("2026.1226.181428"),
					}, 1),
					"digests": matchers.EachLike(map[string]any{
						"image":  matchers.Like("qits/build-images/release-tools"),
						"digest": matchers.Regex("sha256:c72a09fad6e69c2220e61bb2c087722adfc090110961c6a47712221aaf702cce", "^sha256:[0-9a-f]{64}$"),
					}, 1),
					"targets": matchers.EachLike(map[string]any{
						"name":    matchers.Like("workstation"),
						"reading": matchers.Regex("NOW", "NOW|LAST_KNOWN|NEVER"),
						"unnamed": matchers.Integer(0),
					}, 1),
				})
			})
		},
		Call: func(ctx context.Context, base string) error {
			return runGcStep(ctx, peer.TargetSystem, gc.StepPinsImagesInUse, base, contracts.Operation{}, nil, nil,
				process.StatusSucceeded)
		},
	}
	return contracts.ConsumerPact{Consumer: consumerName, Provider: "qits-system-goservice", Rows: []contracts.Row{row}}
}

// baselinePinsPact is the gc's question to the git host for the test baselines to keep (qits-5380). By
// hand, as runnerPinsPact: the git host's published golden masters do not hold the state yet.
func baselinePinsPact(trigger contracts.Trigger) contracts.ConsumerPact {
	pins := map[string]any{}
	for _, src := range gc.PinSources {
		if src.Member != "" {
			pins[src.Member] = map[string]any{"pins": []any{}}
		}
	}
	body := map[string]any{"pins": pins}
	row := contracts.Row{
		Trigger:     trigger,
		State:       "a repository with test baselines",
		OperationID: "listBaselinePins",
		Client:      peerCallSite,
		Exchange: func(i *consumer.V4UnconfiguredInteraction) *consumer.V4InteractionWithResponse {
			return i.WithRequest("POST", gc.BaselinePinsPath, func(b *consumer.V4RequestBuilder) {
				b.JSONBody(body)
			}).WillRespondWith(http.StatusOK, func(b *consumer.V4ResponseBuilder) {
				b.Header("Content-Type", matchers.Regex("application/json", "application/json.*"))
				b.JSONBody(map[string]any{
					"generatedAt": matchers.Regex("2026-01-01T00:00:00Z", isoInstant),
					"refs":        matchers.Integer(7),
					"blobs":       matchers.EachLike(matchers.Regex(strings.Repeat("03", 32), "^[0-9a-f]{64}$"), 1),
				})
			})
		},
		Call: func(ctx context.Context, base string) error {
			raw, err := json.Marshal(body)
			if err != nil {
				return err
			}
			return runGcStep(ctx, peer.TargetGithost, gc.StepPinsBaselines, base, contracts.Operation{Body: raw}, nil,
				arrangePinsFromBody, process.StatusSucceeded)
		},
	}
	return contracts.ConsumerPact{Consumer: consumerName, Provider: "qits-githost-goservice", Rows: []contracts.Row{row}}
}

// staleBranchesPact is the gc's sweep of the stale branches of finished items (qits-5441), as it
// reports and as it removes. By hand, as runnerPinsPact: qits-projects' published golden masters do
// not hold the state yet.
func staleBranchesPact(trigger contracts.Trigger) contracts.ConsumerPact {
	const branch, commit = "ticket/contract-00000001-1", "0000000000000000000000000000000000000001"
	row := func(onlyReport bool, variant string) contracts.Row {
		return contracts.Row{
			Trigger: trigger,
			State:   "a finished ticket with a stale branch",
			Params: map[string]any{
				"projectId": "00000000-0000-4000-8000-000000000001", "qualifiedId": "contract-00000001-1", "repoName": "contract-service",
			},
			OperationID: "sweepStaleBranches",
			Variant:     variant,
			Client:      peerCallSite,
			Exchange: func(i *consumer.V4UnconfiguredInteraction) *consumer.V4InteractionWithResponse {
				return i.WithRequest("POST", gc.StaleBranchesPath, func(b *consumer.V4RequestBuilder) {
					b.JSONBody(map[string]any{"dryRun": onlyReport})
				}).WillRespondWith(http.StatusOK, func(b *consumer.V4ResponseBuilder) {
					b.Header("Content-Type", matchers.Regex("application/json", "application/json.*"))
					b.JSONBody(map[string]any{
						"repositoriesExamined": matchers.Integer(2),
						"branchesExamined":     matchers.Integer(3),
						"removed": matchers.EachLike(map[string]any{
							"project":    matchers.Like("contract-00000001"),
							"repository": matchers.Like("contract-service"),
							"branch":     matchers.Like(branch),
							"item":       matchers.Like("contract-00000001-1"),
							"commit":     matchers.Regex(commit, "^[0-9a-f]{40}$"),
						}, 1),
						"kept": matchers.EachLike(map[string]any{
							"reason": matchers.Like("YOUNG"), "count": matchers.Integer(1),
						}, 1),
						"errors": []any{},
						"more":   matchers.Like(false),
					})
				})
			},
			Call: func(ctx context.Context, base string) error {
				proc := gc.New(bothLists())
				proc.StaleBranchesOnlyReport = onlyReport
				rc := process.NewRunContext("00000000-0000-4000-8000-000000000001", false,
					httpClientForTarget(peer.TargetProjects, base, "a-contract-test-bearer"))
				for _, s := range proc.Steps() {
					if s.ID != gc.StepBranchesStale {
						continue
					}
					if res := s.Body(ctx, rc); res.Status != process.StatusSucceeded {
						return fmt.Errorf("step %s ended %s: %+v", s.ID, res.Status, res.Answer)
					}
					return nil
				}
				return fmt.Errorf("no gc step %q", gc.StepBranchesStale)
			},
		}
	}
	return contracts.ConsumerPact{Consumer: consumerName, Provider: "qits-projects-goservice", Rows: []contracts.Row{
		row(true, "(only a report)"), row(false, "(removing)"),
	}}
}

const isoInstant = `^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$`

// sentBaselinesPact is artifacts.plan and artifacts.sweep with the baseline pins (qits-5380): the
// recorded request of the state without them, and the member. By hand, as qits-artifacts' published
// golden masters do not hold the state yet.
func sentBaselinesPact(t *testing.T, trigger contracts.Trigger, masters *contracts.GoldenMasters) contracts.ConsumerPact {
	t.Helper()
	row := func(stepID, opID, path string, answer map[string]any) contracts.Row {
		op, err := masters.Operation("a registry with unpinned identities", opID)
		if err != nil {
			t.Fatal(err)
		}
		var body map[string]map[string]any
		if err := json.Unmarshal(op.Body, &body); err != nil {
			t.Fatal(err)
		}
		body["pins"]["nodeImages"] = sentNodeImages
		body["pins"]["baselines"] = map[string]any{
			"generatedAt": "2026-12-26T12:00:00Z", "refs": 7, "blobs": []string{strings.Repeat("03", 32)},
		}
		return contracts.Row{
			Trigger:     trigger,
			State:       "a registry with a test baseline that a release names",
			OperationID: opID,
			Client:      peerCallSite,
			Exchange: func(i *consumer.V4UnconfiguredInteraction) *consumer.V4InteractionWithResponse {
				return i.WithRequest("POST", path, func(b *consumer.V4RequestBuilder) {
					b.JSONBody(body)
				}).WillRespondWith(http.StatusOK, func(b *consumer.V4ResponseBuilder) {
					b.Header("Content-Type", matchers.Regex("application/json", "application/json.*"))
					b.JSONBody(answer)
				})
			},
			Call: func(ctx context.Context, base string) error {
				raw, err := json.Marshal(body)
				if err != nil {
					return err
				}
				return runGcStep(ctx, peer.TargetArtifacts, stepID, base, contracts.Operation{Body: raw}, nil,
					arrangePinsFromBody, process.StatusSucceeded)
			},
		}
	}
	count := matchers.Integer(1)
	baselines := func(counts ...string) any {
		line := map[string]any{"type": "ci-baselines"}
		for _, name := range counts {
			line[name] = count
		}
		return matchers.ArrayContaining([]any{line})
	}
	return contracts.ConsumerPact{Consumer: consumerName, Provider: "qits-artifacts-goservice", Rows: []contracts.Row{
		row(gc.StepArtifactsPlan, "planGcWithSuppliedPins", "/artifacts/api/gc/plan", map[string]any{
			"summary": map[string]any{
				"identitiesCondemned": count, "reclaimable": matchers.Like("5 B"),
				"reclaimableBytes": count, "executable": matchers.Like(true),
			},
			"types": baselines("deadCount", "keptCount"),
		}),
		row(gc.StepArtifactsSweep, "sweepGc", "/artifacts/api/gc/sweep", map[string]any{
			"sweep": map[string]any{"blobsUnlinked": count, "bytesReclaimed": count},
			"types": baselines("deletedCount", "keptCount", "withheldCount", "remainingCount"),
		}),
	}}
}

// sentNodeImages is the member nodeImages of the requests to qits-artifacts (qits-5958).
var sentNodeImages = map[string]any{
	"generatedAt": "2026-12-30T04:00:00Z",
	"pins":        []any{map[string]any{"image": "qits/nodes-control", "version": "2026.1230.24044"}},
	"digests":     []any{sentNodeDigest},
}

const sentNodeDigest = "sha256:c72a09fad6e69c2220e61bb2c087722adfc090110961c6a47712221aaf702cce"

// changedPins is a request of a golden master with other pins.
func changedPins(t *testing.T, body json.RawMessage, change func(map[string]any)) []byte {
	t.Helper()
	var doc map[string]map[string]any
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatal(err)
	}
	change(doc["pins"])
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func fromNodesAlone(_ json.RawMessage, cfg *config.GcConfig, _ *process.RunContext) {
	cfg.ImagesInUseFrom = config.ImagesInUseFromNodes
}

// sentNodeImagesPact is the request with the images of the nodes alone (qits-5958): the plan that
// pins.comparison judges by, and the sweep once qits-system is no source any more. By hand, as
// runnerPinsPact: qits-artifacts' published golden masters do not hold the state yet.
func sentNodeImagesPact(t *testing.T, trigger contracts.Trigger, masters *contracts.GoldenMasters) contracts.ConsumerPact {
	t.Helper()
	row := func(stepID, opID, path string, arrange arrangeFunc, answer map[string]any) contracts.Row {
		op, err := masters.Operation("a registry with unpinned identities", opID)
		if err != nil {
			t.Fatal(err)
		}
		raw := changedPins(t, op.Body, func(pins map[string]any) {
			delete(pins, "runnerImages")
			pins["nodeImages"] = sentNodeImages
		})
		var body any
		if err := json.Unmarshal(raw, &body); err != nil {
			t.Fatal(err)
		}
		return contracts.Row{
			Trigger:     trigger,
			State:       "a registry handed the images of the nodes instead of the runner images",
			OperationID: opID,
			Client:      peerCallSite,
			Exchange: func(i *consumer.V4UnconfiguredInteraction) *consumer.V4InteractionWithResponse {
				return i.WithRequest("POST", path, func(b *consumer.V4RequestBuilder) {
					b.JSONBody(body)
				}).WillRespondWith(http.StatusOK, func(b *consumer.V4ResponseBuilder) {
					b.Header("Content-Type", matchers.Regex("application/json", "application/json.*"))
					b.JSONBody(answer)
				})
			},
			Call: func(ctx context.Context, base string) error {
				return runGcStep(ctx, peer.TargetArtifacts, stepID, base, contracts.Operation{Body: raw}, nil, arrange, process.StatusSucceeded)
			},
		}
	}
	anyList := map[string]any{"pact:matcher:type": "type", "min": 0, "value": []any{}}
	return contracts.ConsumerPact{Consumer: consumerName, Provider: "qits-artifacts-goservice", Rows: []contracts.Row{
		row(gc.StepPinsComparison, "planGcWithSuppliedPins", "/artifacts/api/gc/plan",
			func(body json.RawMessage, cfg *config.GcConfig, rc *process.RunContext) {
				arrangePinsFromBody(body, cfg, rc)
				none := noImagesInUse
				rc.Record(gc.StepPinsRunnerImages, json.RawMessage(none), &none)
				rc.DryRun = true // it then fails unless it can read the plan
			},
			map[string]any{
				"executable": true,
				"types":      matchers.ArrayContaining([]any{map[string]any{"type": "oci-images", "error": nil, "dead": anyList, "kept": anyList}}),
			}),
		row(gc.StepArtifactsSweep, "sweepGc", "/artifacts/api/gc/sweep",
			func(body json.RawMessage, cfg *config.GcConfig, rc *process.RunContext) {
				arrangePinsFromBody(body, cfg, rc)
				fromNodesAlone(body, cfg, rc)
			},
			map[string]any{
				"aborted": nil,
				"sweep":   map[string]any{"blobsUnlinked": matchers.Integer(1), "bytesReclaimed": matchers.Integer(1)},
			}),
	}}
}

// nodesRow is one read of nodes-control that is not a step of its own.
func nodesRow(trigger contracts.Trigger, state, opID string, consumes, anyLen []string, read func(context.Context, peer.Client, string) error) contracts.GoldenRow {
	headers := map[string]string{"Authorization": "{authorization}"}
	return contracts.GoldenRow{
		Trigger: trigger, State: state, OperationID: opID, Client: peerCallSite, Consumes: consumes, AnyLength: anyLen, RequestHeaders: headers,
		Call: func(ctx context.Context, base string, op contracts.Operation) error {
			return read(ctx, httpClientForTarget(peer.TargetNodes, base, bearerForOp(op, headers)), op.Params["node"])
		},
	}
}

// keepsElements binds each recorded node by its own shape: one that never joined has nulls.
func keepsElements(row contracts.GoldenRow) contracts.GoldenRow {
	row.KeepsElements = []string{"$"}
	return row
}

func TestOwnPacts(t *testing.T) {
	for _, p := range ownPacts(t) {
		p.Run(t)
	}
}

func TestEveryCallHasAPact(t *testing.T) {
	contracts.Guard(t, contracts.GuardOptions{
		Pacts: ownPacts(t),
	})
}

// --- Helpers driving real production steps against pact mock servers ----------------------------

type arrangeFunc func(body json.RawMessage, cfg *config.GcConfig, rc *process.RunContext)

func gcStepRow(
	trigger contracts.Trigger,
	target, stepID, state, opID, variant string,
	consumes, anyLen []string,
	reqHeaders map[string]string,
	arrange arrangeFunc,
) contracts.GoldenRow {
	return gcStepRowWithStatus(trigger, target, stepID, state, opID, variant, consumes, anyLen, reqHeaders, arrange, process.StatusSucceeded)
}

func gcStepRowWithStatus(
	trigger contracts.Trigger,
	target, stepID, state, opID, variant string,
	consumes, anyLen []string,
	reqHeaders map[string]string,
	arrange arrangeFunc,
	wantStatus process.RunStatus,
) contracts.GoldenRow {
	return contracts.GoldenRow{
		Trigger:        trigger,
		State:          state,
		OperationID:    opID,
		Variant:        variant,
		Client:         peerCallSite,
		Consumes:       consumes,
		AnyLength:      anyLen,
		RequestHeaders: reqHeaders,
		Call: func(ctx context.Context, base string, op contracts.Operation) error {
			return runGcStep(ctx, target, stepID, base, op, reqHeaders, arrange, wantStatus)
		},
	}
}

func bearerForOp(op contracts.Operation, reqHeaders map[string]string) string {
	if _, pinned := reqHeaders["Authorization"]; pinned {
		if authz := op.Params["authorization"]; strings.HasPrefix(authz, "Bearer ") {
			return strings.TrimPrefix(authz, "Bearer ")
		}
	}
	return "a-contract-test-bearer"
}

func httpClientForTarget(target, base, bearer string) *peer.HTTPClient {
	targets := config.TestTargets()
	switch target {
	case peer.TargetArtifacts:
		targets.Artifacts = base
	case peer.TargetSystem:
		targets.System = base
	case peer.TargetDeployments:
		targets.Deployments = base
	case peer.TargetProjects:
		targets.Projects = base
	case peer.TargetGithost:
		targets.Githost = base
	case peer.TargetWorkspaces:
		targets.Workspaces = base
	case peer.TargetMaintenance:
		targets.Maintenance = base
	case peer.TargetIdp:
		targets.Idp = base
	case peer.TargetToggles:
		targets.Toggles = base
	case peer.TargetNodes:
		targets.Nodes = base
	}
	c := peer.NewHTTPClient(targets, 10*time.Second, peer.TokenFunc(func(context.Context) (string, error) {
		return bearer, nil
	}), nil)
	c.HTTP = http.DefaultClient
	return c
}

func runGcStep(
	ctx context.Context,
	target, stepID, base string,
	op contracts.Operation,
	reqHeaders map[string]string,
	arrange arrangeFunc,
	wantStatus process.RunStatus,
) error {
	cfg := bothLists()
	dryRun := false
	if len(op.Body) > 0 {
		var probe struct {
			DryRun bool `json:"dryRun"`
		}
		if json.Unmarshal(op.Body, &probe) == nil {
			dryRun = probe.DryRun
		}
	}
	client := httpClientForTarget(target, base, bearerForOp(op, reqHeaders))
	rc := process.NewRunContext("00000000-0000-4000-8000-000000000001", dryRun, client)
	if arrange != nil {
		// As the step sends it: each {param} its example, not its name.
		arrange([]byte(op.Example(string(op.Body))), &cfg, rc)
	}
	proc := gc.New(cfg)
	proc.Sleeper = func(context.Context, time.Duration) error { return nil }
	var def *process.StepDefinition
	for _, s := range proc.Steps() {
		if s.ID == stepID {
			sc := s
			def = &sc
			break
		}
	}
	if def == nil {
		return fmt.Errorf("no gc step %q", stepID)
	}
	res := def.Body(ctx, rc)
	if res.Status != wantStatus {
		errText := ""
		if res.Error != nil {
			errText = *res.Error
		}
		return fmt.Errorf("step %s ended %s (want %s): %s", stepID, res.Status, wantStatus, errText)
	}
	return nil
}

// hostStepRow is a row of one host step against one target's door: body is the request the step
// sends with the shipped gc config (nil for a GET), recorded instead of the provider's fixture.
func hostStepRow(
	trigger contracts.Trigger,
	stepID, opID string,
	body []byte,
	consumes, anyLen []string,
	arrange arrangeFunc,
) contracts.GoldenRow {
	row := contracts.GoldenRow{
		Trigger:     trigger,
		State:       "a connected target with a lease container",
		OperationID: opID,
		Client:      peerCallSite,
		Consumes:    consumes,
		AnyLength:   anyLen,
		Call: func(ctx context.Context, base string, op contracts.Operation) error {
			return runHostStep(ctx, stepID, base, op.Params["targetId"], body, arrange)
		},
	}
	if body != nil {
		row.Body = body
		row.BodyType = "application/json"
	}
	return row
}

// listedTargets answers the target list with one connected target and passes every other call
// to the real client, so a host step reaches exactly one door of the mock server.
type listedTargets struct {
	peer.Client
	targetID string
}

func (l listedTargets) Get(ctx context.Context, target, path string) peer.Exchange {
	if target == peer.TargetSystem && path == gc.TargetsPath {
		fake := testkit.NewFakePeers()
		fake.Answer(gc.TargetsPath, testkit.OkAnswer(
			fmt.Sprintf(`[{"id":%q,"name":"lab","connected":true,"hostCleanup":"OWN"}]`, l.targetID)))
		return fake.Get(ctx, target, path)
	}
	return l.Client.Get(ctx, target, path)
}

func runHostStep(ctx context.Context, stepID, base, targetID string, body []byte, arrange arrangeFunc) error {
	cfg := bothLists()
	dryRun := false
	if len(body) > 0 {
		var probe struct {
			DryRun bool `json:"dryRun"`
		}
		if json.Unmarshal(body, &probe) == nil {
			dryRun = probe.DryRun
		}
	}
	client := listedTargets{
		Client:   httpClientForTarget(peer.TargetSystem, base, "a-contract-test-bearer"),
		targetID: targetID,
	}
	rc := process.NewRunContext("00000000-0000-4000-8000-000000000001", dryRun, client)
	if arrange != nil {
		arrange(body, &cfg, rc)
	}
	proc := gc.New(cfg)
	for _, s := range proc.Steps() {
		if s.ID != stepID {
			continue
		}
		res := s.Body(ctx, rc)
		if res.Status != process.StatusSucceeded {
			errText := ""
			if res.Error != nil {
				errText = *res.Error
			}
			return fmt.Errorf("step %s ended %s: %s", stepID, res.Status, errText)
		}
		return nil
	}
	return fmt.Errorf("no gc step %q", stepID)
}

func listHostTargets(ctx context.Context, base string) error {
	client := httpClientForTarget(peer.TargetSystem, base, "a-contract-test-bearer")
	targets, _, err := gc.ListTargets(ctx, client)
	if err != nil {
		return err
	}
	for _, t := range targets {
		if t.ID != "" && t.Name != "" && t.Connected && t.HostCleanup != "" {
			return nil
		}
	}
	return fmt.Errorf("no connected target with an id, a name and a host cleanup scope in %+v", targets)
}

func runScanStep(ctx context.Context, base, stepID string, op contracts.Operation) error {
	cfg := config.ShippedDefaults("").Scan
	client := httpClientForTarget(peer.TargetMaintenance, base, "a-contract-test-bearer")
	rc := process.NewRunContext("00000000-0000-4000-8000-000000000001", false, client)
	if stepID == scan.InternalFollow {
		id := op.Params["scanId"]
		raw := json.RawMessage(fmt.Sprintf(`{"id":%q}`, id))
		s := string(raw)
		rc.Record(scan.InternalRequest, raw, &s)
	}
	proc := scan.New(cfg)
	proc.Sleeper = func(context.Context, time.Duration) error { return nil }
	for _, s := range proc.Steps() {
		if s.ID == stepID {
			res := s.Body(ctx, rc)
			if res.Status != process.StatusSucceeded {
				errText := ""
				if res.Error != nil {
					errText = *res.Error
				}
				return fmt.Errorf("step %s ended %s: %s", stepID, res.Status, errText)
			}
			return nil
		}
	}
	return fmt.Errorf("no scan step %q", stepID)
}

func runSbomCheckStep(ctx context.Context, base string) error {
	cfg := config.ShippedDefaults("").SbomCheck
	client := httpClientForTarget(peer.TargetMaintenance, base, "a-contract-test-bearer")
	rc := process.NewRunContext("00000000-0000-4000-8000-000000000001", false, client)
	proc := sbomcheck.New(cfg)
	res := proc.Steps()[0].Body(ctx, rc)
	if res.Status != process.StatusSucceeded {
		errText := ""
		if res.Error != nil {
			errText = *res.Error
		}
		return fmt.Errorf("step %s ended %s: %s", sbomcheck.Check, res.Status, errText)
	}
	return nil
}

type splitPeerClient struct {
	realTarget string
	real       peer.Client
	fake       *testkit.FakePeers
}

func (s *splitPeerClient) URL(target, path string) string {
	if target == s.realTarget {
		return s.real.URL(target, path)
	}
	return s.fake.URL(target, path)
}

func (s *splitPeerClient) Get(ctx context.Context, target, path string) peer.Exchange {
	if target == s.realTarget {
		return s.real.Get(ctx, target, path)
	}
	return s.fake.Get(ctx, target, path)
}

func (s *splitPeerClient) GetWithTimeout(ctx context.Context, target, path string, timeout time.Duration) peer.Exchange {
	if target == s.realTarget {
		return s.real.GetWithTimeout(ctx, target, path, timeout)
	}
	return s.fake.GetWithTimeout(ctx, target, path, timeout)
}

func (s *splitPeerClient) Post(ctx context.Context, target, path string, body *string) peer.Exchange {
	if target == s.realTarget {
		return s.real.Post(ctx, target, path, body)
	}
	return s.fake.Post(ctx, target, path, body)
}

func (s *splitPeerClient) PostWithTimeout(ctx context.Context, target, path string, body *string, timeout time.Duration) peer.Exchange {
	if target == s.realTarget {
		return s.real.PostWithTimeout(ctx, target, path, body, timeout)
	}
	return s.fake.PostWithTimeout(ctx, target, path, body, timeout)
}

// noImagesInUse, as the images in use and as those of the agents, leaves the runner images of a
// recorded body as they are.
const noImagesInUse = `{"pins":[],"targets":[]}`

func callArtifactsCleanup(ctx context.Context, base string, op contracts.Operation) error {
	fake := testkit.NewFakePeers()
	var doc struct {
		Pins map[string]json.RawMessage `json:"pins"`
	}
	if err := json.Unmarshal(op.Body, &doc); err != nil {
		return err
	}
	for _, src := range gc.PinSources {
		if raw, ok := doc.Pins[src.Member]; ok {
			fake.Answer(src.Path, testkit.OkAnswer(string(raw)))
		}
	}
	fake.Answer("/system/api/pins/images-in-use", testkit.OkAnswer(noImagesInUse))
	fake.Answer("/nodes/api/pins/images", testkit.OkAnswer(noImagesInUse))
	fake.AnswerNodes(testkit.ANode("laptop", testkit.NodeImage("registry.qits.example.org/qits/build-images/release-tools", "", sentNodeDigest)))
	realClient := httpClientForTarget(peer.TargetArtifacts, base, "a-contract-test-bearer")
	split := &splitPeerClient{realTarget: peer.TargetArtifacts, real: realClient, fake: fake}
	cleanup := gc.NewArtifactsCleanup(bothLists(), split)
	cleanup.Sleeper = func(context.Context, time.Duration) error { return nil }
	cleanup.Now = func() time.Time { return time.Date(2026, 12, 30, 4, 0, 0, 0, time.UTC) }
	ex := cleanup.Repositories(ctx)
	if !ex.Answer.OK() {
		return fmt.Errorf("artifacts cleanup answered error=%v status=%v", ex.Answer.Error, ex.Answer.HTTPStatus)
	}
	return nil
}

// arrangeBuildImagePins records the pins that containers.build-cache names as keepImages (qits-5447).
func arrangeBuildImagePins(_ json.RawMessage, _ *config.GcConfig, rc *process.RunContext) {
	for id, text := range map[string]string{
		gc.StepPinsDependencies: `{"pins":[{"ecosystem":"docker","name":"qits/workspace-base","version":"2026.1001.1"}]}`,
		gc.StepPinsMirrorImages: `[{"name":"node","version":"24-alpine"}]`,
	} {
		rc.Record(id, json.RawMessage(text), &text)
	}
}

func arrangePinsFromBody(body json.RawMessage, _ *config.GcConfig, rc *process.RunContext) {
	var doc struct {
		Pins map[string]json.RawMessage `json:"pins"`
	}
	if json.Unmarshal(body, &doc) != nil {
		return
	}
	for _, src := range gc.PinSources {
		if raw, ok := doc.Pins[src.Member]; ok && len(raw) > 0 {
			s := string(raw)
			rc.Record(src.StepID, raw, &s)
		}
	}
	inUse := noImagesInUse
	rc.Record(gc.StepPinsImagesInUse, json.RawMessage(inUse), &inUse)
	rc.Record(gc.StepPinsAgentImages, json.RawMessage(inUse), &inUse)
	if raw, ok := doc.Pins["nodeImages"]; ok { // the step's answer has the same members
		s := string(raw)
		rc.Record(gc.StepPinsNodeImages, raw, &s)
	}
	if raw, ok := doc.Pins["baselines"]; ok {
		s := string(raw)
		rc.Record(gc.StepPinsBaselines, raw, &s)
	}
}

// sweptProject is the slug of the project of qits-workspaces' states.
const sweptProject = "contract-qits"

func arrangeCatalogueFromBody(body json.RawMessage, cfg *config.GcConfig, rc *process.RunContext) {
	var doc struct {
		Repositories []map[string]any `json:"repositories"`
		KeepPrefixes []string         `json:"keepPrefixes"`
	}
	if json.Unmarshal(body, &doc) != nil {
		return
	}
	for _, r := range doc.Repositories {
		r["projectSlug"] = sweptProject
	}
	raw, _ := json.Marshal(map[string]any{"repositories": doc.Repositories})
	s := string(raw)
	rc.Record(gc.StepReposCatalogue, raw, &s)
	cfg.BranchKeepPrefixes = doc.KeepPrefixes
}

func arrangeClaimsFromBody(body json.RawMessage, _ *config.GcConfig, rc *process.RunContext) {
	var doc struct {
		Claims json.RawMessage `json:"claims"`
	}
	if json.Unmarshal(body, &doc) != nil {
		return
	}
	raw, _ := json.Marshal(map[string]json.RawMessage{"claims": doc.Claims})
	s := string(raw)
	rc.Record(gc.StepClaimsIdpClients, raw, &s)
}

func arrangeMirrorPinsFromBody(body json.RawMessage, _ *config.GcConfig, rc *process.RunContext) {
	var doc struct {
		Pins struct {
			Images json.RawMessage `json:"images"`
		} `json:"pins"`
	}
	if json.Unmarshal(body, &doc) != nil || len(doc.Pins.Images) == 0 {
		return
	}
	s := string(doc.Pins.Images)
	rc.Record(gc.StepPinsMirrorImages, doc.Pins.Images, &s)
}

// bothLists has every source of the pins, also those that are read only on the way back to qits-system.
func bothLists() config.GcConfig {
	cfg := config.ShippedDefaults("").Gc
	cfg.ImagesInUseFrom = config.ImagesInUseFromBoth
	return cfg
}
