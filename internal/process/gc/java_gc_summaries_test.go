package gc_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-orchestrator-goservice/internal/process/gc"
)

// Ported from GcSummariesTest: every reader over the answers it is written for and over answers it
// is not. A missing field answers a sentence, never a panic; a nil answer is the peer that sent no
// JSON at all.

type summaryCase struct {
	name string
	fn   func(json.RawMessage) string
	in   string // "" stands for no JSON answer at all (Java's null)
	want string
}

func runSummaryCases(t *testing.T, cases []summaryCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var raw json.RawMessage
			if tc.in != "" {
				if !json.Valid([]byte(tc.in)) {
					t.Fatalf("test input is not JSON: %s", tc.in)
				}
				raw = json.RawMessage(tc.in)
			}
			if got := tc.fn(raw); got != tc.want {
				t.Errorf("got  %q\nwant %q", got, tc.want)
			}
		})
	}
}

func TestJavaGcSummariesStoreAndPins(t *testing.T) {
	runSummaryCases(t, []summaryCase{
		// theStoreSummaryIsTheRegistrysOwnFourFigures
		{"store figures", gc.StoreUsage,
			`{"diskTotalBytes":51200000000,"ociUnionBytes":50700000000,"docsBytes":164200000,"sbomBytes":112600000}`,
			"store 51.2 GB (oci 50.7 GB, docs 164.2 MB, sboms 112.6 MB)"},
		// aStoreAnswerWithNothingInItReadsAsZeroesRatherThanFailing
		{"store no answer", gc.StoreUsage, "", "no store figures in the answer"},
		{"store unknown shape", gc.StoreUsage, `{"nope":1}`, "store 0 B (oci 0 B, docs 0 B, sboms 0 B)"},
		// theDependencyPinsCountBothTheReferencesAndWhoMakesThem
		{"dependency pins plural", gc.DependencyPins,
			`{"repositories":[{"name":"qits-githost-service"},{"name":"qits-workspace-daemon"}],
			  "pins":[{"ecosystem":"maven","name":"eu.wohlben.qits:qits-blobstore"},
			          {"ecosystem":"npm","name":"@qits/ui-components"},
			          {"ecosystem":"docker","name":"qits/workspace-base"}]}`,
			"3 manifest pins across 2 repositories"},
		{"dependency pins singular", gc.DependencyPins,
			`{"repositories":[{"name":"qits-ci-service"}],"pins":[{"name":"a"}]}`,
			"1 manifest pin across 1 repository"},
		// aDependencyAnswerThisReaderDoesNotRecogniseIsStillASentence
		{"dependency pins no answer", gc.DependencyPins, "", "0 manifest pins across 0 repositories"},
		{"dependency pins unknown shape", gc.DependencyPins, `{"message":"never scanned"}`, "0 manifest pins across 0 repositories"},
		// theLaunchPinsSayWhoseStartTheyAreAboutAndThatItIsTodays
		{"workspace launch pins", gc.WorkspaceLaunchPins,
			`{"pins":[{"image":"qits/workspace","version":"2026.903.120000","launches":"workspace"},
			          {"image":"qits/workspace-editor","version":"2026.904.100239","launches":"editor"}]}`,
			"2 launch images — what a workspace/editor start would pull today"},
		{"project launch pins", gc.ProjectLaunchPins,
			`{"pins":[{"image":"qits/project-agent","version":"2026.903.090000","launches":"agent"},
			          {"image":"qits/workspace","version":"2026.903.120000","launches":"refinement"}]}`,
			"2 launch images — what an agent/refinement start would pull today"},
		// aLaunchPinAnswerCanBeSingularEmptyOrUnreadableAndIsStillASentence
		{"launch pin singular", gc.WorkspaceLaunchPins, `{"pins":[{"image":"qits/workspace"}]}`,
			"1 launch image — what a workspace/editor start would pull today"},
		{"launch pins empty", gc.ProjectLaunchPins, `{"pins":[]}`,
			"0 launch images — what an agent/refinement start would pull today"},
		{"launch pins no answer", gc.WorkspaceLaunchPins, "",
			"0 launch images — what a workspace/editor start would pull today"},
		{"launch pins unknown shape", gc.ProjectLaunchPins, `{"message":"forbidden"}`,
			"0 launch images — what an agent/refinement start would pull today"},
		{"runner image pins", gc.RunnerImagePins,
			`{"pins":[{"targets":[{"name":"a"},{"name":"b"}]},{"targets":[{"name":"a"}]}]}`,
			"2 runner images (2 targets)"},
		{"runner image pin of the service alone", gc.RunnerImagePins, `{"pins":[{"targets":[],"service":true}]}`,
			"1 runner image (0 targets)"},
		{"runner image pin with no targets member", gc.RunnerImagePins,
			`{"pins":[{"image":"qits/qits-system-runner","version":"1","service":true}]}`,
			"1 runner image (0 targets)"},
		{"runner image service pin with empty targets", gc.RunnerImagePins,
			`{"pins":[{"image":"qits/qits-system-runner","version":"1","targets":[],"service":true},
			          {"image":"qits/qits-system-runner-go","version":"2","targets":[{"name":"a","reason":"PINNED"}]}]}`,
			"2 runner images (1 target)"},
		{"runner image pins no answer", gc.RunnerImagePins, "", "0 runner images (0 targets)"},
		// Not in the Java class: the deployment pin reader, one and many.
		{"deployment pins singular", gc.DeploymentPins, `{"pins":[{"applicationName":"qits-ci"}]}`, "1 application pinned"},
		{"deployment pins no answer", gc.DeploymentPins, "", "0 applications pinned"},
		// theMirrorImagePinsAreCountedAndNothingMore
		{"mirror image pins", gc.MirrorImagePins,
			`[{"name":"hub/library/postgres","version":"18.4"},{"name":"node","version":"24-alpine"}]`,
			"2 image pins — what qits-mirror keeps its mirrored tags by"},
		{"mirror image pin singular", gc.MirrorImagePins, `[{"name":"node","version":"24"}]`,
			"1 image pin — what qits-mirror keeps its mirrored tags by"},
		{"mirror image pins not an array", gc.MirrorImagePins, `{"message":"not an array"}`,
			"0 image pins — what qits-mirror keeps its mirrored tags by"},
		{"mirror image pins no answer", gc.MirrorImagePins, "",
			"0 image pins — what qits-mirror keeps its mirrored tags by"},
		// Not in the Java class: the githost catalogue reader.
		{"catalogue singular", gc.RepositoryCatalogue, `{"repositories":[{"id":"r-1"}]}`, "1 repository in the catalogue"},
		{"catalogue no answer", gc.RepositoryCatalogue, "", "0 repositories in the catalogue"},
	})
}

func TestJavaGcSummariesTagsSweep(t *testing.T) {
	runSummaryCases(t, []summaryCase{
		// theTagSweepReportsWhatWasDecommissionedByHostAndTwinAndWhatWasKept
		{"real sweep", gc.TagsSweep,
			`{"dryRun":false,"repositories":2,"examined":52,
			  "deleted":[{"repository":"qits-ci","tag":"2026.814.090000","host":true,"twin":true},
			             {"repository":"qits-ci","tag":"2026.813.070000","host":true,"twin":false},
			             {"repository":"qits-docs","tag":"2026.812.050000","host":false,"twin":true}],
			  "kept":{"newest":40,"pinnedVersion":6,"gitlink":3,"inFlight":1,"young":2},
			  "errors":["qits-gateway: push failed"]}`,
			"3 tags decommissioned across 2 repositories (2 host, 2 twin); kept: newest 40, pinnedVersion 6, gitlink 3, inFlight 1, young 2; 1 error"},
		// theTagSweepOnADryRunSaysWouldDecommissionInsteadOfDecommissioned
		{"dry sweep", gc.TagsSweep,
			`{"dryRun":true,"repositories":1,"examined":1,
			  "deleted":[{"repository":"qits-ci","tag":"2026.814.090000","host":true,"twin":false}],
			  "kept":{"newest":0,"pinnedVersion":0,"gitlink":0,"inFlight":0,"young":0},"errors":[]}`,
			"1 tags would be decommissioned across 1 repositories (1 host, 0 twin); kept: newest 0, pinnedVersion 0, gitlink 0, inFlight 0, young 0; 0 errors"},
		// aTagSweepAnswerThisReaderDoesNotRecogniseIsStillASentence
		{"no answer", gc.TagsSweep, "", "no tag-sweep report in the answer"},
		{"unknown shape", gc.TagsSweep, `{"message":"never scanned"}`,
			"0 tags decommissioned across 0 repositories (0 host, 0 twin); kept: newest 0, pinnedVersion 0, gitlink 0, inFlight 0, young 0; 0 errors"},
	})
}

func TestJavaGcSummariesArtifacts(t *testing.T) {
	refusedAndRepaired := `{"dryRun":false,"aborted":null,
	  "types":[{"type":"ci-screenshots","error":"IllegalStateException: stub"},
	           {"type":"maven-packages","error":null},{"type":"npm-packages"}],
	  "sweep":{"blobsUnlinked":3,"bytesReclaimed":3000},
	  "warnings":[{"type":"maven-packages","repository":"maven","identity":"g:a:1","problem":"its pom could not be read (gone)","action":"kept"},
	              {"type":"oci-images","repository":"qits","identity":"app@sha256:1","problem":"the manifest cannot be read","action":"removed"}]}`
	problems := "1 type refused (ci-screenshots); 2 warnings: maven-packages g:a:1, oci-images app@sha256:1"

	planWithWarning := `{"summary":{"executable":true,"identitiesCondemned":2,"reclaimable":"1.0 kB"},
	  "types":[{"type":"docs","error":"refused"}],"warnings":[{"type":"go-modules","identity":"m@v1.0.0"}]}`

	var warnings []string
	for i := 1; i <= 7; i++ {
		warnings = append(warnings, fmt.Sprintf(`{"type":"npm-packages","identity":"p@%d"}`, i))
	}
	sevenWarnings := `{"warnings":[` + strings.Join(warnings, ",") + `]}`

	runSummaryCases(t, []summaryCase{
		// theArtifactsSweepReportsBlobsUnlinkedAndBytesReclaimed
		{"sweep figures", gc.ArtifactsSweep,
			`{"dryRun":false,"aborted":null,"sweep":{"blobsUnlinked":91,"bytesReclaimed":17800000000,"withheldByGraceWindow":4,"withheldBytes":100,"stillReferenced":7,"alreadyGone":0,"unlinkedBlobIds":[]}}`,
			"91 blobs unlinked, 17.8 GB reclaimed"},
		// anAbortedSweepReportsTheAbortEvenThoughSweepIsPresentAndZeroed
		{"aborted with zeroed sweep", gc.ArtifactsSweep,
			`{"dryRun":false,"aborted":"the run was aborted before anything was deleted: pins.deployments unread","sweep":{"blobsUnlinked":0,"bytesReclaimed":0}}`,
			"aborted: the run was aborted before anything was deleted: pins.deployments unread"},
		// anAbortedSweepWithNoSweepSectionAtAllStillReportsTheAbort
		{"aborted without sweep", gc.ArtifactsSweep, `{"dryRun":false,"aborted":"pins.deployments unread"}`,
			"aborted: pins.deployments unread"},
		// aSweepThatRefusedATypeOrRepairedABrokenItemNamesThemAndReportsAProblem
		{"refused and repaired problems", gc.ArtifactsSweepProblems, refusedAndRepaired, problems},
		{"refused and repaired summary", gc.ArtifactsSweep, refusedAndRepaired, "3 blobs unlinked, 3.0 kB reclaimed; " + problems},
		// anAbortedSweepIsAProblemNamedByItsAbortAlone
		{"abort is the only problem", gc.ArtifactsSweepProblems,
			`{"aborted":"pins.deployments unread","types":[{"type":"docs","error":"pins.deployments unread"}]}`,
			"aborted: pins.deployments unread"},
		// aCleanSweepWithOrWithoutAWarningsFieldReportsNoProblem (Java's null is Go's "")
		{"clean sweep no warnings field", gc.ArtifactsSweepProblems,
			`{"aborted":null,"types":[{"type":"docs","error":null}],"sweep":{"blobsUnlinked":0,"bytesReclaimed":0}}`, ""},
		{"clean sweep empty warnings", gc.ArtifactsSweepProblems, `{"aborted":null,"warnings":[]}`, ""},
		{"clean sweep no answer", gc.ArtifactsSweepProblems, "", ""},
		// thePlanNamesItsWarningsAndOnlyThemAreItsProblem
		{"plan with warning", gc.ArtifactsPlan, planWithWarning,
			"2 identities, 1.0 kB reclaimable, executable=true; 1 warning: go-modules m@v1.0.0"},
		{"plan problems are its warnings", gc.ArtifactsPlanProblems, planWithWarning, "1 warning: go-modules m@v1.0.0"},
		{"plan type errors are no problem", gc.ArtifactsPlanProblems, `{"summary":{"executable":true},"types":[{"error":"x"}]}`, ""},
		// manyWarningsAreCountedAndTheFirstFiveNamed
		{"seven warnings, five named", gc.ArtifactsPlanProblems, sevenWarnings,
			"7 warnings: npm-packages p@1, npm-packages p@2, npm-packages p@3, npm-packages p@4, npm-packages p@5, …"},
		// anArtifactsSweepAnswerThisReaderDoesNotRecogniseIsStillASentence
		{"sweep no answer", gc.ArtifactsSweep, "", "no sweep outcome in the answer"},
		{"sweep unknown shape", gc.ArtifactsSweep, `{"message":"never ran"}`, "no sweep outcome in the answer"},
		// Not in the Java class: the plan's own figures and its fallbacks.
		{"plan bytes when no reclaimable text", gc.ArtifactsPlan,
			`{"summary":{"executable":false,"identitiesCondemned":1,"reclaimableBytes":2500}}`,
			"1 identities, 2.5 kB reclaimable, executable=false"},
		{"plan no answer", gc.ArtifactsPlan, "", "no plan summary in the answer"},
		{"plan without summary", gc.ArtifactsPlan, `{"types":[]}`, "no plan summary in the answer"},
		{"nameless refused type and warning", gc.ArtifactsSweepProblems,
			`{"types":[{"error":"x"},{"type":"a","error":"y"}],"warnings":[{}]}`,
			"2 types refused (?, a); 1 warning: ? ?"},
		{"problems of an unreadable answer", gc.ArtifactsSweepProblems, `[1]`, ""},
	})
}

func TestJavaGcSummariesServiceClients(t *testing.T) {
	runSummaryCases(t, []summaryCase{
		// theClaimsReadCountsClaimsAndTheApplicationsHoldingThem
		{"claims plural", gc.IdpClientClaims,
			`{"claims":[
			  {"clientId":"dev-qits-ci","applicationName":"qits-ci","environmentName":"dev","createdAt":"2026-09-01T00:00:00Z"},
			  {"clientId":"prod-qits-ci","applicationName":"qits-ci","environmentName":"prod","createdAt":"2026-09-01T00:00:00Z"},
			  {"clientId":"dev-qits-orchestrator","applicationName":"qits-orchestrator","environmentName":"dev","createdAt":"2026-09-02T00:00:00Z"}]}`,
			"3 service-client claims across 2 applications"},
		{"claims singular", gc.IdpClientClaims, `{"claims":[{"clientId":"a","applicationName":"qits-a"}]}`,
			"1 service-client claim across 1 application"},
		// aClaimsAnswerWithNoClaimsInItIsStillASentence
		{"claims no answer", gc.IdpClientClaims, "", "0 service-client claims across 0 applications"},
		{"claims unknown shape", gc.IdpClientClaims, `{"message":"nope"}`, "0 service-client claims across 0 applications"},
		// theServiceClientSweepNamesWhatItRemovedAndCountsWhatItKeptByReason
		{"sweep removed and kept", gc.IdpServiceClients,
			`{"dryRun":false,
			  "removed":[{"clientId":"dev-qits-old","reason":"unclaimed"},{"clientId":"dev-qits-gone","reason":"unclaimed"}],
			  "kept":[{"clientId":"dev-qits-ci","reason":"claimed"},{"clientId":"dev-qits-new","reason":"grace"},{"clientId":"dev-qits-orchestrator","reason":"caller"}],
			  "keptCounts":{"claimed":1,"grace":1,"caller":1}}`,
			"removed 2 service clients (dev-qits-old, dev-qits-gone); kept 3 (claimed 1, grace 1, caller 1)"},
		// theServiceClientSweepOnADryRunSaysWouldRemoveAndNamesAtMostFive
		{"dry sweep names five", gc.IdpServiceClients,
			`{"dryRun":true,
			  "removed":[{"clientId":"c1"},{"clientId":"c2"},{"clientId":"c3"},{"clientId":"c4"},{"clientId":"c5"},{"clientId":"c6"},{"clientId":"c7"}],
			  "kept":[],"keptCounts":{"claimed":0,"grace":0,"caller":0}}`,
			"would remove 7 service clients (c1, c2, c3, c4, c5, …); kept 0 (claimed 0, grace 0, caller 0)"},
		{"dry sweep singular", gc.IdpServiceClients,
			`{"dryRun":true,"removed":[{"clientId":"c1"}],"kept":[{"clientId":"k1"},{"clientId":"k2"}],"keptCounts":{"claimed":2,"grace":0,"caller":0}}`,
			"would remove 1 service client (c1); kept 2 (claimed 2, grace 0, caller 0)"},
		// aServiceClientAnswerThisReaderDoesNotRecogniseIsStillASentence
		{"sweep no answer", gc.IdpServiceClients, "", "no service-client report in the answer"},
		{"sweep unknown shape", gc.IdpServiceClients, `{"message":"never swept"}`,
			"removed 0 service clients; kept 0 (claimed 0, grace 0, caller 0)"},
		// Not in the Java class: a removed row without its id.
		{"nameless client", gc.IdpServiceClients, `{"removed":[{}]}`,
			"removed 1 service client (?); kept 0 (claimed 0, grace 0, caller 0)"},
	})
}

func TestJavaGcSummariesHostStores(t *testing.T) {
	runSummaryCases(t, []summaryCase{
		// theVolumeCollectionCountsByThePeersOwnReasonsOutOfWhatItExamined
		{"volumes by reason", gc.Volumes,
			`{"dryRun":false,"examined":129,"removedByReason":{"anonymous":4},"keptByReason":{"too-young":3,"unmanaged":120,"live-row":2},
			  "removed":[{"name":"a","reason":"anonymous"}],"kept":[],"failed":[]}`,
			"4 volumes removed (anonymous 4), 125 kept (too-young 3, unmanaged 120, live-row 2) of 129 examined"},
		// aVolumeCollectionWithNothingToCountByReasonSaysSoWithoutParentheses
		{"volumes empty reason map", gc.Volumes,
			`{"examined":2,"removedByReason":{},"keptByReason":{"unmanaged":2},"removed":[],"kept":[{"name":"x"},{"name":"y"}]}`,
			"0 volumes removed, 2 kept (unmanaged 2) of 2 examined"},
		// anOlderContainersAnswerWithOnlyTheListsIsCountedByTheirLengths
		{"volumes lists only", gc.Volumes,
			`{"dryRun":false,"removed":[{"name":"a"},{"name":"b"}],"kept":[{"name":"c"}],"failed":[]}`,
			"2 volumes removed, 1 kept"},
		{"volumes unknown shape", gc.Volumes, `{"message":"x"}`, "0 volumes removed, 0 kept"},
		{"volumes no answer", gc.Volumes, "", "no volume figures in the answer"},
		// Not in the Java class: reason maps that are not objects fall back to the lists, and a
		// fractional count is read as what it can be.
		{"volumes reason map not an object", gc.Volumes,
			`{"removed":[{}],"kept":[{}],"removedByReason":[1],"keptByReason":"x"}`,
			"1 volumes removed, 1 kept"},
		{"volumes fractional count", gc.Volumes, `{"removedByReason":{"a":2,"b":1.5}}`,
			"3 volumes removed (a 2, b 1), 0 kept"},
		// Not in the Java class: one builder, no figures, and images with blank reasons.
		{"build cache one builder", gc.BuildCache, `{"host":{"reclaimedBytes":0},"builders":[{"reclaimedBytes":1000}]}`,
			"host 0 B reclaimed, 1 builder 1.0 kB reclaimed"},
		{"build cache no answer", gc.BuildCache, "", "no build cache figures in the answer"},
		{"images blank reasons", gc.Images, `{"removed":[{"reason":""}],"kept":[],"bytesReclaimed":0}`,
			"1 images removed, 0 B reclaimed, 0 kept"},
		{"images no answer", gc.Images, "", "no image figures in the answer"},
		{"disk usage zero reclaimable", gc.DiskUsage,
			`{"types":[{"Type":"Local Volumes","Size":"48MB","Reclaimable":"0B (0%)"},{"Type":"Images","Size":"1GB","Reclaimable":""},{"Type":"Build Cache","Size":"2GB","Reclaimable":"0.0B"}]}`,
			"volumes 48MB, images 1GB, build cache 2GB"},
		{"branches no answer", gc.BranchesSweep, "", "no sweep report in the answer"},
		{"branches one error", gc.BranchesSweep, `{"repositoriesExamined":1,"branchesExamined":2,"removed":[],"errors":["x"]}`,
			"removed 0 of 2 branches across 1 repositories, 1 error"},
	})
}

func TestJavaGcSummariesMirrorAndToggles(t *testing.T) {
	mirrorTypes := `"types":[
	  {"type":"npm-proxy","condemned":2,"deleted":2,"kept":5,"pinned":0,"errors":[],"failure":null},
	  {"type":"oci-mirror","condemned":3,"deleted":2,"kept":9,"pinned":7,"errors":["hub/library/x:1 could not be deleted"],"failure":null},
	  {"type":"maven-proxy","condemned":0,"deleted":0,"kept":0,"pinned":0,"errors":[],"failure":"the store would not answer"}]`

	var filed []string
	for i := 1; i <= 6; i++ {
		filed = append(filed, fmt.Sprintf(`{"slug":"t%d"}`, i))
	}

	runSummaryCases(t, []summaryCase{
		// theMirrorSweepSumsTheMirrorsOwnPerTypeFiguresAndSaysWhatJudgedTheTags
		{"mirror real sweep", gc.MirrorSweep,
			`{"dryRun":false,"pins":{"supplied":true,"images":31},` + mirrorTypes +
				`,"blobs":{"unlinked":6,"reclaimedBytes":1200000000,"reclaimable":9,"reclaimableBytes":2000000000}}`,
			"deleted 4 cached entries, kept 14 (7 pinned) across 3 cache types; 6 blobs unlinked, 1.2 GB reclaimed; tags judged by 31 image pins; 1 error; failed: maven-proxy"},
		// aDryMirrorSweepCountsWhatIsCondemnedAndWhatIsReclaimable
		{"mirror dry sweep", gc.MirrorSweep,
			`{"dryRun":true,"pins":{"supplied":false,"images":0},` + mirrorTypes +
				`,"blobs":{"unlinked":0,"reclaimedBytes":0,"reclaimable":9,"reclaimableBytes":2000000000}}`,
			"would delete 5 cached entries, kept 14 (7 pinned) across 3 cache types; 9 blobs reclaimable (2.0 GB); tags judged by the mirror's own window, no image pins; 1 error; failed: maven-proxy"},
		// aMirrorSweepAnswerWithNothingInItReadsAsZeroesRatherThanFailing
		{"mirror no answer", gc.MirrorSweep, "", "no mirror sweep report in the answer"},
		{"mirror unknown shape", gc.MirrorSweep, `{"nope":1}`,
			"deleted 0 cached entries, kept 0 (0 pinned) across 0 cache types; 0 blobs unlinked, 0 B reclaimed; tags judged by the mirror's own window, no image pins; 0 errors"},
		// Not in the Java class: one entry of one nameless type.
		{"mirror one nameless type", gc.MirrorSweep, `{"types":[{"deleted":1,"failure":"x"}]}`,
			"deleted 1 cached entry, kept 0 (0 pinned) across 1 cache type; 0 blobs unlinked, 0 B reclaimed; tags judged by the mirror's own window, no image pins; 0 errors; failed: ?"},
		// aRetirementReportIsQuotedNeverReJudged
		{"retirement real run", gc.TogglesRetirement,
			`{"dryRun":false,"used":["a","b"],"filed":[{"slug":"toggles-smoke","ticket":"qits-2799"},{"slug":"old-banner","ticket":"qits-2800"}],
			  "kept":[{},{},{}],"dropped":[{}],"failed":[{"slug":"x","error":"projects 503"}]}`,
			"filed 2 removal tickets (toggles-smoke qits-2799, old-banner qits-2800); kept 3; dropped 1; 2 toggles used by a deployed pact; 1 failed"},
		// aDryRetirementReportSaysWhatItWouldFileAndDrop
		{"retirement dry run", gc.TogglesRetirement,
			`{"dryRun":true,"used":[],"filed":[{"slug":"toggles-smoke","ticket":null}],"kept":[],"dropped":[],"failed":[]}`,
			"would file 1 removal ticket (toggles-smoke); kept 0; would drop 0; 0 toggles used by a deployed pact; 0 failed"},
		// aRetirementAnswerWithNothingInItReadsAsZeroes
		{"retirement no answer", gc.TogglesRetirement, "", "no retirement report in the answer"},
		{"retirement unknown shape", gc.TogglesRetirement, `{"nope":1}`,
			"filed 0 removal tickets; kept 0; dropped 0; 0 toggles used by a deployed pact; 0 failed"},
		// Not in the Java class: more than five filed, and a row without a slug.
		{"retirement names five", gc.TogglesRetirement, `{"filed":[` + strings.Join(filed, ",") + `,{}]}`,
			"filed 7 removal tickets (t1, t2, t3, t4, t5, …); kept 0; dropped 0; 0 toggles used by a deployed pact; 0 failed"},
		{"retirement nameless", gc.TogglesRetirement, `{"filed":[{"ticket":"qits-1"}]}`,
			"filed 1 removal ticket (? qits-1); kept 0; dropped 0; 0 toggles used by a deployed pact; 0 failed"},
	})
}

func TestBytesScalesToTheLargestUnit(t *testing.T) {
	if got := gc.Bytes(5_000_000_000_000_000_000); got != "5000.0 PB" {
		t.Errorf("Bytes(5e18) = %q", got)
	}
}
