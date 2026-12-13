package eu.wohlben.qits.orchestrator.process;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import eu.wohlben.qits.orchestrator.entity.OpRun;
import eu.wohlben.qits.orchestrator.entity.OpStep;
import eu.wohlben.qits.orchestrator.peer.FakePeers;
import eu.wohlben.qits.orchestrator.persistence.RunStore;
import eu.wohlben.qits.orchestrator.run.RunExecutor;
import eu.wohlben.qits.orchestrator.run.RunStatus;
import eu.wohlben.qits.orchestrator.run.RunTrigger;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The gc process against faked peers: the twenty-one steps, the bodies they send, the summaries they
 * read back, and what a broken pin read does.
 *
 * <p>The peers are {@link FakePeers}, an {@code @Alternative} over {@code PeerClient}'s two call
 * methods — so the urls asserted here are the real ones, resolved from the shipped target
 * configuration, and a wrong path or a wrong peer fails.
 */
@QuarkusTest
class GcProcessTest {

  private static final ObjectMapper JSON = new ObjectMapper();

  private static final String USAGE = "/containers/api/gc/usage";
  private static final String STORE = "/artifacts/api/store/summary";
  private static final String DEPLOYMENT_PINS = "/deployments/api/pins";
  /** qits-ci's daemon pin, read by {@code pins.ci} until qits-ci was retired (qits-3874). */
  private static final String RETIRED_CI_PIN = "/ci/api/daemon";
  private static final String DEPENDENCY_PINS = "/maintenance/api/pins";
  private static final String WORKSPACE_LAUNCH_PINS = "/workspaces/api/pins";
  private static final String PROJECT_LAUNCH_PINS = "/projects/api/pins";
  private static final String PLAN = "/artifacts/api/gc/plan";
  private static final String SWEEP = "/artifacts/api/gc/sweep";
  private static final String IMAGES = "/containers/api/gc/images";
  private static final String VOLUMES = "/containers/api/gc/volumes";
  private static final String BUILD_CACHE = "/containers/api/gc/build-cache";
  private static final String CATALOGUE = "/githost/api/repository-records";
  private static final String BRANCHES = "/workspaces/api/gc/branches";
  private static final String TAGS = "/githost/api/gc/tags";
  private static final String CLAIMS = "/deployments/api/claims/idp-clients";
  private static final String SERVICE_CLIENTS = "/idp/api/gc/service-clients";
  private static final String MIRROR_IMAGE_PINS = "/maintenance/api/pins/images";
  private static final String MIRROR_SWEEP = "/mirror/api/gc/sweep";
  private static final String RETIREMENT = "/toggles/api/retirement/runs";
  private static final String DRY_RETIREMENT = RETIREMENT + "?dryRun=true";

  /** qits-toggles' retirement report (qits-2703), as the door answers a real run. */
  private static final String RETIREMENT_REPORT =
      """
      {"dryRun":false,"at":"2026-11-26T03:00:00Z","used":["new-release-page"],
       "filed":[{"slug":"toggles-smoke","ticket":"qits-2799","unusedSince":"2026-11-26T15:06:51Z"}],
       "kept":[{"slug":"new-release-page","reason":"USED","ticket":null}],
       "dropped":[],"failed":[]}
      """;

  private static final String IMAGE_PINS =
      """
      [{"name":"hub/library/postgres","version":"18.4"},{"name":"node","version":"24-alpine"}]
      """;

  private static final String PIN_EDGES =
      "pins.deployments,pins.dependencies,pins.workspaces,pins.projects";

  /**
   * Every path a deleting step calls. A run with an unread pin source calls none of them — except
   * qits-mirror's sweep, which is not here: its fail-safe is the mirror's own (qits-2253).
   */
  private static final List<String> DELETERS =
      List.of(PLAN, SWEEP, IMAGES, VOLUMES, BUILD_CACHE, BRANCHES, TAGS, SERVICE_CLIENTS);

  private void assertNoDeleterWasCalled() {
    for (String path : DELETERS) {
      assertTrue(peers.bodiesFor(path).isEmpty(), path + " was called with a pin source unread");
    }
  }

  @Inject RunExecutor executor;

  @Inject RunStore runs;

  @Inject FakePeers peers;

  @Inject eu.wohlben.qits.orchestrator.process.gc.GcProcess process;

  @BeforeEach
  void scriptEveryPeerAsHealthy() {
    peers.reset();
    peers.answer(
        USAGE,
        FakePeers.Scripted.ok(
            """
            {"images":{"count":41,"active":19,"sizeBytes":43500000000,"reclaimableBytes":19300000000},
             "containers":{"count":19,"active":19,"sizeBytes":120000,"reclaimableBytes":0},
             "volumes":{"count":31,"active":22,"sizeBytes":8100000000,"reclaimableBytes":900000000},
             "buildCache":{"count":812,"active":0,"sizeBytes":35100000000,"reclaimableBytes":35100000000}}
            """));
    peers.answer(
        STORE,
        FakePeers.Scripted.ok(
            """
            {"diskTotalBytes":51200000000,"ociUnionBytes":50700000000,
             "docsBytes":164200000,"sbomBytes":112600000}
            """));
    peers.answer(
        DEPENDENCY_PINS,
        FakePeers.Scripted.ok(
            """
            {"generatedAt":"2026-09-04T20:00:00Z",
             "repositories":[{"name":"qits-githost-service","status":"OK"},
                             {"name":"qits-workspace-daemon","status":"OK"}],
             "pins":[{"ecosystem":"maven","name":"eu.wohlben.qits:qits-blobstore",
                      "version":"2026.903.85122","repository":"qits-githost-service",
                      "manifestPath":"pom.xml"},
                     {"ecosystem":"npm","name":"@qits/ui-components","version":"2026.902.204627",
                      "repository":"qits-githost-service","manifestPath":"package.json"},
                     {"ecosystem":"docker","name":"qits/workspace-base","version":"2026.902.143920",
                      "repository":"qits-workspace-daemon","manifestPath":"docker/Dockerfile"}]}
            """));
    // THE LAUNCH PINS: each launching service reads its OWN resolved config and says what a start
    // would pull TODAY.
    peers.answer(
        WORKSPACE_LAUNCH_PINS,
        FakePeers.Scripted.ok(
            """
            {"generatedAt":"2026-09-05T06:00:00Z",
             "pins":[{"image":"qits/workspace","version":"2026.903.120000","launches":"workspace"},
                     {"image":"qits/workspace-editor","version":"2026.904.100239",
                      "launches":"editor"}]}
            """));
    peers.answer(
        PROJECT_LAUNCH_PINS,
        FakePeers.Scripted.ok(
            """
            {"generatedAt":"2026-09-05T06:00:00Z",
             "pins":[{"image":"qits/project-agent","version":"2026.903.090000","launches":"agent"},
                     {"image":"qits/workspace","version":"2026.903.120000",
                      "launches":"refinement"}]}
            """));
    peers.answer(
        DEPLOYMENT_PINS,
        FakePeers.Scripted.ok(
            """
            {"pins":[{"applicationName":"qits-ci","shas":["aaa111","bbb222"]},
                     {"applicationName":"qits-gateway","shas":["ccc333"]}]}
            """));
    peers.answer(
        PLAN,
        FakePeers.Scripted.ok(
            """
            {"summary":{"executable":true,"headline":"…","identitiesCondemned":128,
                        "blobsSweepable":91,"reclaimableBytes":19300000000,
                        "reclaimable":"19.3 GB","withheldByGraceWindow":4,"types":[]}}
            """));
    peers.answer(
        SWEEP,
        FakePeers.Scripted.ok(
            """
            {"dryRun":false,"aborted":null,
             "sweep":{"blobsUnlinked":91,"bytesReclaimed":17800000000,"withheldByGraceWindow":4,
                      "withheldBytes":100,"stillReferenced":7,"alreadyGone":0,"unlinkedBlobIds":[]}}
            """));
    peers.answer(
        IMAGES,
        FakePeers.Scripted.ok(
            """
            {"dryRun":false,"examined":73,"bytesReclaimed":9400000000,
             "removed":[{"id":"sha256:1","tags":[],"sizeBytes":1,"reason":"unreferenced"}],
             "kept":[{"id":"sha256:2","tags":["qits/qits-ci:aaa111"],"sizeBytes":2,"reason":"pinned"},
                     {"id":"sha256:3","tags":[],"sizeBytes":3,"reason":"in-use"}],
             "failed":[]}
            """));
    peers.answer(
        VOLUMES,
        FakePeers.Scripted.ok(
            """
            {"dryRun":false,
             "removed":[{"name":"a","reason":"managed-no-row"},{"name":"b","reason":"anonymous"}],
             "kept":[{"name":"c","reason":"unmanaged"}],"failed":[]}
            """));
    peers.answer(
        BUILD_CACHE,
        FakePeers.Scripted.ok(
            """
            {"dryRun":false,"host":{"reclaimedBytes":12600000000,"detail":"…"},
             "builders":[{"container":"buildx_buildkit_x0","reclaimedBytes":3100000000,
                          "detail":"…","error":null}]}
            """));
    peers.answer(
        CATALOGUE,
        FakePeers.Scripted.ok(
            """
            {"repositories":[{"id":"r-1","projectId":"p-1","name":"qits-ci","mainBranch":"main",
                              "declared":true},
                             {"id":"r-2","projectId":"p-1","name":"qits-docs","mainBranch":"main",
                              "declared":true}]}
            """));
    peers.answer(
        BRANCHES,
        FakePeers.Scripted.ok(
            """
            {"dryRun":false,"repositoriesExamined":2,"branchesExamined":9,
             "removed":[{"repositoryId":"r-1","repositoryName":"qits-ci","branch":"old-work"}],
             "errors":[]}
            """));
    peers.answer(
        TAGS,
        FakePeers.Scripted.ok(
            """
            {"dryRun":false,"repositories":2,"examined":31,
             "deleted":[{"repository":"qits-ci","tag":"2026.814.090000","host":true,"twin":true}],
             "kept":{"newest":2,"pinnedVersion":2,"gitlink":1,"inFlight":0,"young":3},
             "errors":[]}
            """));
    peers.answer(
        CLAIMS,
        FakePeers.Scripted.ok(
            """
            {"claims":[{"clientId":"dev-qits-ci","applicationName":"qits-ci",
                        "environmentName":"dev","createdAt":"2026-09-01T10:00:00Z"},
                       {"clientId":"dev-qits-orchestrator","applicationName":"qits-orchestrator",
                        "environmentName":"dev","createdAt":"2026-09-02T10:00:00Z"}]}
            """));
    peers.answer(
        SERVICE_CLIENTS,
        FakePeers.Scripted.ok(
            """
            {"dryRun":false,
             "removed":[{"clientId":"dev-qits-retired","createdAt":"2026-08-01T10:00:00Z",
                         "createdBy":"qits-deployments","reason":"unclaimed"}],
             "kept":[{"clientId":"dev-qits-ci","createdAt":"2026-09-01T10:00:00Z",
                      "createdBy":"qits-deployments","reason":"claimed"},
                     {"clientId":"dev-qits-orchestrator","createdAt":"2026-09-02T10:00:00Z",
                      "createdBy":"qits-deployments","reason":"caller"}],
             "keptCounts":{"claimed":1,"grace":0,"caller":1}}
            """));
    peers.answer(MIRROR_IMAGE_PINS, FakePeers.Scripted.ok(IMAGE_PINS));
    peers.answer(RETIREMENT, FakePeers.Scripted.ok(RETIREMENT_REPORT));
    peers.answer(
        DRY_RETIREMENT,
        FakePeers.Scripted.ok(RETIREMENT_REPORT.replace("\"dryRun\":false", "\"dryRun\":true")));
    peers.answer(
        MIRROR_SWEEP,
        FakePeers.Scripted.ok(
            """
            {"startedAt":"2026-11-16T03:00:00Z","dryRun":false,"pins":{"supplied":true,"images":2},
             "types":[{"type":"npm-proxy","window":"P30D","condemned":3,"superseded":0,"unpinned":0,
                       "deleted":3,"kept":40,"pinned":0,"withheld":0,"errors":[],"failure":null,
                       "note":null},
                      {"type":"oci-mirror","window":"P30D","condemned":2,"superseded":0,
                       "unpinned":2,"deleted":2,"kept":5,"pinned":4,"withheld":0,"errors":[],
                       "failure":null,"note":null}],
             "blobs":{"reclaimable":7,"reclaimableBytes":2400000000,"unlinked":7,
                      "reclaimedBytes":2400000000,"withheld":0,"withheldBytes":0,
                      "stillReferenced":0,"alreadyGone":0},
             "summary":"Cache eviction: …"}
            """));
  }

  /**
   * A poll, the way a deployment does it.
   *
   * <p><b>The clear is load-bearing.</b> A {@code @QuarkusTest} holds ONE request context for the
   * whole test method, so one Hibernate session serves every read here and would answer every poll
   * out of its first-level cache — the run row would stay RUNNING forever while the worker thread
   * closed it in another session. In a deployment each poll is a fresh HTTP request with a session
   * of its own; clearing is how the suite gets the same thing.
   */
  private void nextPoll() {
    runs.getEntityManager().clear();
  }

  private OpRun awaitClosed(UUID id) {
    Instant deadline = Instant.now().plus(Duration.ofSeconds(60));
    while (Instant.now().isBefore(deadline)) {
      nextPoll();
      OpRun run = runs.run(id).orElseThrow();
      if (!RunStatus.RUNNING.name().equals(run.status)) {
        return run;
      }
      try {
        Thread.sleep(20);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
    }
    throw new AssertionError("the gc run " + id + " never finished");
  }

  private Map<String, OpStep> stepsOf(UUID id) {
    nextPoll();
    Map<String, OpStep> byId = new LinkedHashMap<>();
    runs.steps(id).forEach(step -> byId.put(step.stepId, step));
    return byId;
  }

  /** An array node's values as strings — Jackson's own stream API is not stable across versions. */
  private static List<String> texts(JsonNode array) {
    List<String> values = new java.util.ArrayList<>();
    array.forEach(value -> values.add(value.asText()));
    return values;
  }

  private static JsonNode json(String text) {
    try {
      return JSON.readTree(text);
    } catch (Exception e) {
      throw new IllegalStateException("not JSON: " + text, e);
    }
  }

  @Test
  void aHealthyPlatformRunsAllTwentyOneStepsAndSummarisesEachFromTheAnswer() {
    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    OpRun run = awaitClosed(id);

    assertEquals(RunStatus.SUCCEEDED.name(), run.status);

    Map<String, OpStep> steps = stepsOf(id);
    assertEquals(
        List.of(
            "usage.before",
            "artifacts.usage.before",
            "pins.deployments",
            "pins.dependencies",
            "pins.workspaces",
            "pins.projects",
            "pins.mirror-images",
            "artifacts.plan",
            "artifacts.sweep",
            "containers.images",
            "containers.volumes",
            "containers.build-cache",
            "repos.catalogue",
            "branches.sweep",
            "tags.sweep",
            "claims.idp-clients",
            "idp.service-clients",
            "mirror.sweep",
            "artifacts.usage.after",
            "usage.after",
            "toggles.retirement"),
        runs.steps(id).stream().map(step -> step.stepId).toList());
    steps.values().forEach(step -> assertEquals(RunStatus.SUCCEEDED.name(), step.status, step.stepId));

    // THE SUMMARIES ARE READINGS OF THE ANSWER, never a second computation of it.
    assertEquals(
        "images 43.5 GB (19.3 GB reclaimable), build cache 35.1 GB",
        steps.get("usage.before").summary);
    // THE SECOND PLANE. The registry's bytes live in qits-artifacts' own store and the docker read
    // above cannot see one of them — a run measured by `docker system df` alone reported a platform
    // that was not growing while 50 GB of registry did.
    assertEquals(
        "store 51.2 GB (oci 50.7 GB, docs 164.2 MB, sboms 112.6 MB)",
        steps.get("artifacts.usage.before").summary);
    assertEquals(
        "store 51.2 GB (oci 50.7 GB, docs 164.2 MB, sboms 112.6 MB)",
        steps.get("artifacts.usage.after").summary);
    assertEquals("2 applications pinned", steps.get("pins.deployments").summary);
    assertEquals("3 manifest pins across 2 repositories", steps.get("pins.dependencies").summary);
    assertEquals(
        "2 launch images — what a workspace/editor start would pull today",
        steps.get("pins.workspaces").summary);
    assertEquals(
        "2 launch images — what an agent/refinement start would pull today",
        steps.get("pins.projects").summary);
    assertEquals("128 identities, 19.3 GB reclaimable, executable=true", steps.get("artifacts.plan").summary);
    assertEquals("91 blobs unlinked, 17.8 GB reclaimed", steps.get("artifacts.sweep").summary);
    assertEquals("1 images removed, 9.4 GB reclaimed, 2 kept", steps.get("containers.images").summary);
    assertEquals("2 volumes removed, 1 kept", steps.get("containers.volumes").summary);
    assertEquals(
        "host 12.6 GB reclaimed, 1 builder 3.1 GB reclaimed",
        steps.get("containers.build-cache").summary);
    assertEquals("2 repositories in the catalogue", steps.get("repos.catalogue").summary);
    assertEquals(
        "removed 1 of 9 branches across 2 repositories", steps.get("branches.sweep").summary);
    assertEquals(
        "1 tags decommissioned across 2 repositories (1 host, 1 twin); kept: newest 2,"
            + " pinnedVersion 2, gitlink 1, inFlight 0, young 3; 0 errors",
        steps.get("tags.sweep").summary);
    assertEquals(
        "2 service-client claims across 2 applications", steps.get("claims.idp-clients").summary);
    assertEquals(
        "removed 1 service client (dev-qits-retired); kept 2 (claimed 1, grace 0, caller 1)",
        steps.get("idp.service-clients").summary);
    assertEquals(
        "2 image pins — what qits-mirror keeps its mirrored tags by",
        steps.get("pins.mirror-images").summary);
    assertEquals(
        "deleted 5 cached entries, kept 45 (4 pinned) across 2 cache types; 7 blobs unlinked,"
            + " 2.4 GB reclaimed; tags judged by 2 image pins; 0 errors",
        steps.get("mirror.sweep").summary);

    // The url is the shipped target plus the shipped path — a wrong peer would fail here. The host
    // is %test's local dev-qits-<alias> value; the deployed edge hosts are the service module's
    // EdgeAddressShippedConfigTest.
    assertEquals(
        "http://dev-qits-deployments:8080/deployments/api/pins",
        steps.get("pins.deployments").requestUrl);
    assertEquals("GET", steps.get("pins.deployments").requestMethod);
    // Every pin read addressed at its own shipped target — a step pointed at the wrong one would
    // still answer here, because one FakePeers script serves all eight, and only the url says which
    // service was actually asked. That matters most for the two effective reads: they ride peers
    // this process already drives, so a path typo is the only thing that could send them astray.
    assertEquals(
        "http://dev-qits-maintenance:8080/maintenance/api/pins",
        steps.get("pins.dependencies").requestUrl);
    assertEquals(
        "http://dev-qits-workspaces-goservice:8080/workspaces/api/pins", steps.get("pins.workspaces").requestUrl);
    assertEquals(
        "http://dev-qits-projects:8080/projects/api/pins", steps.get("pins.projects").requestUrl);
    assertEquals(
        "http://dev-qits-artifacts:8080/artifacts/api/store/summary",
        steps.get("artifacts.usage.before").requestUrl);
    assertEquals(200, steps.get("usage.after").httpStatus);
    // The answer is stored whole, which is what an investigation reads.
    assertTrue(steps.get("containers.images").responseBody.contains("bytesReclaimed"));
    assertEquals(
        "http://dev-qits-githost-goservice:8080/githost/api/gc/tags", steps.get("tags.sweep").requestUrl);
    assertEquals("POST", steps.get("tags.sweep").requestMethod);
    // The claims are read from the deployer, the sweep is asked of qits-idp — the eighth target.
    assertEquals(
        "http://dev-qits-deployments:8080/deployments/api/claims/idp-clients",
        steps.get("claims.idp-clients").requestUrl);
    assertEquals("GET", steps.get("claims.idp-clients").requestMethod);
    assertEquals(
        "http://dev-qits-idp:8080/idp/api/gc/service-clients",
        steps.get("idp.service-clients").requestUrl);
    assertEquals("POST", steps.get("idp.service-clients").requestMethod);
    // The mirror's image pins ride qits-maintenance, the sweep is asked of qits-mirror — the ninth.
    assertEquals(
        "http://dev-qits-maintenance:8080/maintenance/api/pins/images",
        steps.get("pins.mirror-images").requestUrl);
    assertEquals("maintenance", steps.get("pins.mirror-images").target);
    assertEquals(
        "http://dev-qits-mirror:8080/mirror/api/gc/sweep", steps.get("mirror.sweep").requestUrl);
    assertEquals("POST", steps.get("mirror.sweep").requestMethod);
    assertEquals("mirror", steps.get("mirror.sweep").target);
    // qits-toggles' retirement run, the tenth peer (qits-2703): the bare path on a real run.
    assertEquals(
        "filed 1 removal ticket (toggles-smoke qits-2799); kept 1; dropped 0; 1 toggle used by a"
            + " deployed pact; 0 failed",
        steps.get("toggles.retirement").summary);
    assertEquals(
        "http://dev-qits-toggles:8080/toggles/api/retirement/runs",
        steps.get("toggles.retirement").requestUrl);
    assertEquals("POST", steps.get("toggles.retirement").requestMethod);
    assertEquals("toggles", steps.get("toggles.retirement").target);
    assertNull(steps.get("toggles.retirement").requestBody);
  }

  // --- the toggles retirement (qits-2703) ----------------------------------------------------------

  @Test
  void theRetirementRunIsLastHasNoEdgeAndNothingWaitsOnIt() {
    List<String> ids = process.steps().stream().map(s -> s.id()).toList();
    assertEquals("toggles.retirement", ids.getLast());
    process.steps()
        .forEach(
            s -> {
              if (s.id().equals("toggles.retirement")) {
                assertTrue(s.dependsOn().isEmpty(), "it deletes nothing, so no pin guards it");
              } else {
                assertFalse(s.dependsOn().contains("toggles.retirement"), s.id());
              }
            });
  }

  @Test
  void aDryGcRunAsksForADryRetirementRun() {
    UUID id = executor.start("gc", RunTrigger.MANUAL, true);
    awaitClosed(id);

    OpStep retirement = step(id, "toggles.retirement");
    assertEquals(RunStatus.SUCCEEDED.name(), retirement.status);
    assertEquals(
        "http://dev-qits-toggles:8080/toggles/api/retirement/runs?dryRun=true",
        retirement.requestUrl);
    assertEquals(1, peers.callsTo(DRY_RETIREMENT));
    assertTrue(
        retirement.summary.startsWith("would file 1 removal ticket (toggles-smoke qits-2799)"),
        retirement.summary);
  }

  @Test
  void aRetirementRunThatFailsClosedIsAFailedStepAndStopsNoStore() {
    // 502: qits-toggles could not read the deployed pacts, so it filed nothing (it fails closed).
    peers.answer(
        RETIREMENT,
        FakePeers.Scripted.status(
            502, "{\"error\":\"qits-maintenance did not answer the deployed pacts\"}"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    OpRun run = awaitClosed(id);

    assertEquals(RunStatus.FAILED.name(), run.status, "the failure is reported");
    OpStep retirement = step(id, "toggles.retirement");
    assertEquals(RunStatus.FAILED.name(), retirement.status);
    assertEquals(502, retirement.httpStatus);
    assertTrue(retirement.error.endsWith("/toggles/api/retirement/runs answered 502"), retirement.error);
    for (String path : DELETERS) {
      assertEquals(1, peers.callsTo(path), path + " must not wait on the retirement run");
    }
    stepsOf(id)
        .forEach(
            (stepId, row) -> {
              if (!stepId.equals("toggles.retirement")) {
                assertEquals(RunStatus.SUCCEEDED.name(), row.status, stepId);
              }
            });
  }

  @Test
  void anUnreachableQitsTogglesIsAFailedStepAndEverythingElseStillRuns() {
    peers.answer(RETIREMENT, FakePeers.Scripted.unreachable("qits-toggles: no route"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    awaitClosed(id);

    assertEquals(RunStatus.FAILED.name(), step(id, "toggles.retirement").status);
    assertEquals(RunStatus.SUCCEEDED.name(), step(id, "usage.after").status);
    assertEquals(1, peers.callsTo(MIRROR_SWEEP));
  }

  // --- the mirror (qits-2253) ---------------------------------------------------------------------

  private OpStep step(UUID id, String stepId) {
    return stepsOf(id).get(stepId);
  }

  @Test
  void theMirrorSweepIsHandedTheImagePinsVerbatimAndNeitherStepHasAnEdge() {
    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    awaitClosed(id);

    assertEquals(
        json("{\"pins\":{\"images\":" + IMAGE_PINS + "},\"dryRun\":false}"),
        json(peers.bodiesFor(MIRROR_SWEEP).getFirst()));
    // Neither waits on anything, and nothing waits on either: the image pins guard the mirror alone.
    assertNull(step(id, "pins.mirror-images").dependsOn);
    assertNull(step(id, "mirror.sweep").dependsOn);
    process.steps()
        .forEach(
            s ->
                assertFalse(
                    s.dependsOn().contains("pins.mirror-images")
                        || s.dependsOn().contains("mirror.sweep"),
                    s.id() + " depends on a mirror step: " + s.dependsOn()));
    // …and they are in no other store's pin body: the artifacts plan and the tag sweep carry the
    // four sources and the retired ciDaemon member, and nothing else.
    assertEquals(5, json(peers.bodiesFor(PLAN).getFirst()).get("pins").size());
    assertEquals(5, json(peers.bodiesFor(TAGS).getFirst()).get("pins").size());
  }

  @Test
  void aDryRunSweepsTheMirrorWithItsFlagAndThePins() {
    UUID id = executor.start("gc", RunTrigger.MANUAL, true);
    awaitClosed(id);

    assertEquals(RunStatus.SUCCEEDED.name(), step(id, "mirror.sweep").status);
    assertEquals(
        json("{\"pins\":{\"images\":" + IMAGE_PINS + "},\"dryRun\":true}"),
        json(peers.bodiesFor(MIRROR_SWEEP).getFirst()));
  }

  /** Every deleter but the mirror's ran once, and so did both closing measurements. */
  private void assertEveryOtherStoreRan(UUID id) {
    for (String path : DELETERS) {
      assertEquals(1, peers.callsTo(path), path + " must not wait on the mirror's image pins");
    }
    Map<String, OpStep> steps = stepsOf(id);
    steps.forEach(
        (stepId, row) -> {
          if (!stepId.equals("pins.mirror-images") && !stepId.equals("mirror.sweep")) {
            assertEquals(RunStatus.SUCCEEDED.name(), row.status, stepId);
          }
        });
  }

  @Test
  void anImagePinReadThatAnswers503EveryTimeStillSweepsTheMirrorWithoutPinsAndHaltsNothing() {
    peers.answer(MIRROR_IMAGE_PINS, FakePeers.Scripted.status(503, NOT_COMPLETE));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    OpRun run = awaitClosed(id);

    // The read failed, and says so — the run is FAILED for it, like any failed step.
    assertEquals(RunStatus.FAILED.name(), run.status);
    assertEquals(ATTEMPTS, peers.callsTo(MIRROR_IMAGE_PINS), "the same 503 retry as every pin read");
    OpStep read = step(id, "pins.mirror-images");
    assertEquals(RunStatus.FAILED.name(), read.status);
    assertTrue(
        read.error.endsWith("/maintenance/api/pins/images answered 503 (" + ATTEMPTS
            + " attempts, 0s apart)"),
        read.error);

    // The sweep still ran, WITHOUT pins — never the 503's body as if it were a pin set — and says
    // why on its row.
    assertEquals(
        json("{\"dryRun\":false}"), json(peers.bodiesFor(MIRROR_SWEEP).getFirst()));
    OpStep sweep = step(id, "mirror.sweep");
    assertEquals(RunStatus.SUCCEEDED.name(), sweep.status);
    assertTrue(
        sweep.summary.startsWith(
            "sent without image pins (pins.mirror-images failed: http://dev-qits-maintenance:8080"
                + "/maintenance/api/pins/images answered 503 (" + ATTEMPTS + " attempts, 0s apart)); "),
        sweep.summary);
    assertEveryOtherStoreRan(id);
  }

  @Test
  void anImagePinReadThatAnswers500FailsAtOnceAndTheMirrorIsSweptWithoutPins() {
    peers.answer(MIRROR_IMAGE_PINS, FakePeers.Scripted.status(500, "{\"message\":\"boom\"}"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    awaitClosed(id);

    assertEquals(1, peers.callsTo(MIRROR_IMAGE_PINS), "a 500 is not asked again");
    assertEquals(RunStatus.FAILED.name(), step(id, "pins.mirror-images").status);
    assertEquals(json("{\"dryRun\":false}"), json(peers.bodiesFor(MIRROR_SWEEP).getFirst()));
    assertTrue(
        step(id, "mirror.sweep").summary.startsWith("sent without image pins (pins.mirror-images"
            + " failed: "),
        step(id, "mirror.sweep").summary);
    assertEveryOtherStoreRan(id);
  }

  @Test
  void anEmptyImagePinSetIsAFailedReadAndIsNeverSent() {
    // qits-mirror answers 400 to an empty image list: to it, that reads as "nothing is pinned".
    peers.answer(MIRROR_IMAGE_PINS, FakePeers.Scripted.ok("[]"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    awaitClosed(id);

    OpStep read = step(id, "pins.mirror-images");
    assertEquals(RunStatus.FAILED.name(), read.status);
    assertTrue(read.error.contains("answered no image pins"), read.error);
    assertEquals(json("{\"dryRun\":false}"), json(peers.bodiesFor(MIRROR_SWEEP).getFirst()));
    assertEveryOtherStoreRan(id);
  }

  @Test
  void anImagePinReadThatHealsAfterA503IsForwardedLikeAnyOther() {
    peers.answerInSequence(
        MIRROR_IMAGE_PINS,
        FakePeers.Scripted.status(503, NOT_COMPLETE),
        FakePeers.Scripted.ok(IMAGE_PINS));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    OpRun run = awaitClosed(id);

    assertEquals(RunStatus.SUCCEEDED.name(), run.status, run.summary);
    assertTrue(
        step(id, "pins.mirror-images").summary.endsWith("(after 2 attempts)"),
        step(id, "pins.mirror-images").summary);
    assertEquals(
        json("{\"pins\":{\"images\":" + IMAGE_PINS + "},\"dryRun\":false}"),
        json(peers.bodiesFor(MIRROR_SWEEP).getFirst()));
  }

  @Test
  void aMirrorThatFailsIsAFailedStepAndStopsNoOtherStore() {
    peers.answer(MIRROR_SWEEP, FakePeers.Scripted.status(409, "{\"message\":\"a sweep is running\"}"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    OpRun run = awaitClosed(id);

    assertEquals(RunStatus.FAILED.name(), run.status);
    OpStep sweep = step(id, "mirror.sweep");
    assertEquals(RunStatus.FAILED.name(), sweep.status);
    assertEquals(409, sweep.httpStatus);
    assertTrue(sweep.error.endsWith("/mirror/api/gc/sweep answered 409"), sweep.error);
    assertEquals(RunStatus.SUCCEEDED.name(), step(id, "pins.mirror-images").status);
    assertEveryOtherStoreRan(id);
  }

  @Test
  void anUnreachableMirrorWithUnreadPinsSaysBothOnItsRow() {
    peers.answer(MIRROR_IMAGE_PINS, FakePeers.Scripted.unreachable("qits-maintenance: no route"));
    peers.answer(MIRROR_SWEEP, FakePeers.Scripted.unreachable("qits-mirror: no route"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    awaitClosed(id);

    OpStep sweep = step(id, "mirror.sweep");
    assertEquals(RunStatus.FAILED.name(), sweep.status);
    assertTrue(
        sweep.error.equals(
            "qits-mirror: no route; sent without image pins (pins.mirror-images failed:"
                + " qits-maintenance: no route)"),
        sweep.error);
    assertEveryOtherStoreRan(id);
  }

  @Test
  void aFailedFourPinReadStillSweepsTheMirror() {
    // The other direction: the four sources guard the other stores, not the mirror's tags.
    peers.answer(DEPLOYMENT_PINS, FakePeers.Scripted.unreachable("qits-deployments: no route"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    awaitClosed(id);

    assertNoDeleterWasCalled();
    assertEquals(RunStatus.SUCCEEDED.name(), step(id, "mirror.sweep").status);
    assertEquals(1, peers.callsTo(MIRROR_SWEEP));
  }

  @Test
  void theServiceClientSweepDependsOnTheClaimsReadAndEveryPinAndEmbedsTheClaimsVerbatim() {
    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    awaitClosed(id);

    assertEquals(
        "claims.idp-clients," + PIN_EDGES,
        runs.steps(id).stream()
            .filter(step -> "idp.service-clients".equals(step.stepId))
            .findFirst()
            .orElseThrow()
            .dependsOn);

    JsonNode body = json(peers.bodiesFor(SERVICE_CLIENTS).getFirst());
    assertFalse(body.get("dryRun").asBoolean());
    // The deployer's claims array, unchanged — every field of every row, re-embedded rather than
    // projected onto a list of ids.
    assertEquals(
        json(
            """
            [{"clientId":"dev-qits-ci","applicationName":"qits-ci",
              "environmentName":"dev","createdAt":"2026-09-01T10:00:00Z"},
             {"clientId":"dev-qits-orchestrator","applicationName":"qits-orchestrator",
              "environmentName":"dev","createdAt":"2026-09-02T10:00:00Z"}]
            """),
        body.get("claims"));
    assertEquals(2, body.size(), "the body is dryRun and claims, nothing else: " + body);
  }

  @Test
  void aBrokenClaimsReadSkipsTheServiceClientSweepAndAsksQitsIdpForNothing() {
    peers.answer(CLAIMS, FakePeers.Scripted.unreachable("qits-deployments: no route"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    OpRun run = awaitClosed(id);

    assertEquals(RunStatus.FAILED.name(), run.status);
    Map<String, OpStep> steps = stepsOf(id);
    assertEquals(RunStatus.FAILED.name(), steps.get("claims.idp-clients").status);
    assertEquals(RunStatus.SKIPPED.name(), steps.get("idp.service-clients").status);
    assertEquals("skipped: claims.idp-clients failed", steps.get("idp.service-clients").error);
    assertNull(steps.get("idp.service-clients").requestUrl);
    assertTrue(
        peers.bodiesFor(SERVICE_CLIENTS).isEmpty(),
        "no service client may be swept against claims nobody could read");
    // Nothing else waits on the claims: every other deleter and both closing measurements ran.
    assertEquals(RunStatus.SUCCEEDED.name(), steps.get("tags.sweep").status);
    assertEquals(RunStatus.SUCCEEDED.name(), steps.get("usage.after").status);
    assertEquals(RunStatus.SUCCEEDED.name(), steps.get("artifacts.usage.after").status);
  }

  @Test
  void aClaimsReadThatAnsweredNoClaimsIsRefusedRatherThanSentAsAnEmptyList() {
    // The read SUCCEEDED, so the edge lets the sweep run — and the body is what refuses: to qits-idp
    // an empty claim set means nothing is claimed, which would condemn every service client.
    peers.answer(CLAIMS, FakePeers.Scripted.ok("{\"claims\":[]}"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    OpRun run = awaitClosed(id);

    assertEquals(RunStatus.FAILED.name(), run.status);
    Map<String, OpStep> steps = stepsOf(id);
    assertEquals(RunStatus.SUCCEEDED.name(), steps.get("claims.idp-clients").status);
    assertEquals(
        "0 service-client claims across 0 applications", steps.get("claims.idp-clients").summary);
    assertEquals(RunStatus.FAILED.name(), steps.get("idp.service-clients").status);
    assertTrue(
        steps.get("idp.service-clients").error.contains("answered no claims"),
        steps.get("idp.service-clients").error);
    assertNull(steps.get("idp.service-clients").requestUrl);
    assertTrue(peers.bodiesFor(SERVICE_CLIENTS).isEmpty(), "an empty claim set must never be sent");
  }

  @Test
  void aClaimsAnswerWithNoClaimsArrayIsRefusedTheSameWay() {
    peers.answer(CLAIMS, FakePeers.Scripted.ok("{\"message\":\"not the claims document\"}"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    awaitClosed(id);

    Map<String, OpStep> steps = stepsOf(id);
    assertEquals(RunStatus.FAILED.name(), steps.get("idp.service-clients").status);
    assertTrue(peers.bodiesFor(SERVICE_CLIENTS).isEmpty(), "a missing claim set must never be sent");
  }

  @Test
  void theTagsSweepStepDependsOnAllFourPinsAndTheCatalogueAndEmbedsThePinsVerbatim() {
    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    awaitClosed(id);

    assertEquals(
        "pins.deployments,pins.dependencies,pins.workspaces,pins.projects,repos.catalogue",
        runs.steps(id).stream()
            .filter(step -> "tags.sweep".equals(step.stepId))
            .findFirst()
            .orElseThrow()
            .dependsOn);

    JsonNode body = json(peers.bodiesFor(TAGS).getFirst());
    assertFalse(body.get("dryRun").asBoolean());
    JsonNode pins = body.get("pins");
    // The same pins object artifacts.plan sends, verbatim — all four sources, and the retired
    // qits-ci member as {}: the githost answers 400 to a body without it (qits-3874).
    assertEquals(
        "qits-ci", pins.get("deployments").get("pins").get(0).get("applicationName").asText());
    assertEquals(JSON.createObjectNode(), pins.get("ciDaemon"));
    assertEquals(
        "eu.wohlben.qits:qits-blobstore",
        pins.get("dependencies").get("pins").get(0).get("name").asText());
    assertEquals(
        "2026.903.120000",
        pins.get("workspaceLaunches").get("pins").get(0).get("version").asText());
    assertEquals(
        "refinement", pins.get("projectLaunches").get("pins").get(1).get("launches").asText());
    assertFalse(pins.has("configuredImages"), "qits-configuration holds no image pins (qits-1176)");
  }

  @Test
  void aBrokenDeploymentPinReadSkipsTheTagsSweepToo() {
    peers.answer(
        DEPLOYMENT_PINS, FakePeers.Scripted.unreachable("qits-platform-deployments: no route"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    awaitClosed(id);

    Map<String, OpStep> steps = stepsOf(id);
    assertEquals(RunStatus.SKIPPED.name(), steps.get("tags.sweep").status);
    assertEquals("skipped: pins.deployments failed", steps.get("tags.sweep").error);
    assertTrue(peers.bodiesFor(TAGS).isEmpty(), "no tag may be decommissioned without every pin source");
  }

  @Test
  void aBrokenCatalogueReadSkipsTheTagsSweepToo() {
    peers.answer(CATALOGUE, FakePeers.Scripted.unreachable("qits-githost: no route"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    awaitClosed(id);

    Map<String, OpStep> steps = stepsOf(id);
    assertEquals(RunStatus.SKIPPED.name(), steps.get("tags.sweep").status);
    assertEquals("skipped: repos.catalogue failed", steps.get("tags.sweep").error);
    assertEquals(RunStatus.SKIPPED.name(), steps.get("branches.sweep").status);
  }

  // --- repos.catalogue: the githost's repository rows (qits-3387) --------------------------------

  @Test
  void theCatalogueIsTheGithostsRowsAndTheBranchSweepGetsIdNameAndMainBranchOfEach() {
    peers.answer(
        CATALOGUE,
        FakePeers.Scripted.ok(
            """
            {"repositories":[
              {"id":"r-1","projectId":"p-1","name":"qits-ci","mainBranch":"trunk","declared":true,
               "shortSlug":"qcis","archived":false},
              {"id":"r-2","projectId":"p-1","name":null,"mainBranch":null,"declared":false},
              {"id":"","name":"no-id"},
              {"name":"no-id-either"}]}
            """));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    awaitClosed(id);

    OpStep catalogue = stepsOf(id).get("repos.catalogue");
    assertEquals(RunStatus.SUCCEEDED.name(), catalogue.status);
    assertEquals("githost", catalogue.target);
    assertEquals("GET", catalogue.requestMethod);
    assertEquals(
        "http://dev-qits-githost-goservice:8080/githost/api/repository-records",
        catalogue.requestUrl);
    assertEquals("4 repositories in the catalogue", catalogue.summary);
    assertEquals(1, peers.callsTo(CATALOGUE));
    assertEquals(0, peers.callsTo("/projects/api/repositories"), "qits-projects is not asked");

    // A row with no id is no repository to sweep; a row not named yet sweeps with empty strings,
    // as it did when qits-projects answered.
    JsonNode repositories = json(peers.bodiesFor(BRANCHES).getFirst()).path("repositories");
    assertEquals(
        json(
            """
            [{"id":"r-1","name":"qits-ci","mainBranch":"trunk"},
             {"id":"r-2","name":"","mainBranch":""}]
            """),
        repositories);
  }

  @Test
  void anEmptyCatalogueSweepsNoRepositoryAndStillRunsTheTagsSweep() {
    peers.answer(CATALOGUE, FakePeers.Scripted.ok("{\"repositories\":[]}"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    awaitClosed(id);

    Map<String, OpStep> steps = stepsOf(id);
    assertEquals(RunStatus.SUCCEEDED.name(), steps.get("repos.catalogue").status);
    assertEquals("0 repositories in the catalogue", steps.get("repos.catalogue").summary);
    assertEquals(0, json(peers.bodiesFor(BRANCHES).getFirst()).path("repositories").size());
    assertEquals(RunStatus.SUCCEEDED.name(), steps.get("tags.sweep").status);
  }

  @Test
  void aGithostThatIsDownFailsTheCatalogueAndSkipsBothSweeps() {
    peers.answer(CATALOGUE, FakePeers.Scripted.unreachable("qits-githost: no route"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    OpRun run = awaitClosed(id);

    assertEquals(RunStatus.FAILED.name(), run.status);
    Map<String, OpStep> steps = stepsOf(id);
    assertEquals(RunStatus.FAILED.name(), steps.get("repos.catalogue").status);
    assertEquals("qits-githost: no route", steps.get("repos.catalogue").error);
    assertEquals("skipped: repos.catalogue failed", steps.get("branches.sweep").error);
    assertEquals("skipped: repos.catalogue failed", steps.get("tags.sweep").error);
    assertTrue(peers.bodiesFor(BRANCHES).isEmpty());
    assertTrue(peers.bodiesFor(TAGS).isEmpty());
    // Nothing else waits on it: the container stores are still collected.
    assertEquals(RunStatus.SUCCEEDED.name(), steps.get("containers.images").status);
  }

  @Test
  void aCatalogueTheGithostRefusesIsAFailedStepNamingTheStatus() {
    peers.answer(CATALOGUE, FakePeers.Scripted.status(403, "{\"error\":\"forbidden\"}"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    awaitClosed(id);

    Map<String, OpStep> steps = stepsOf(id);
    OpStep catalogue = steps.get("repos.catalogue");
    assertEquals(RunStatus.FAILED.name(), catalogue.status);
    assertEquals(403, catalogue.httpStatus);
    assertEquals(
        "http://dev-qits-githost-goservice:8080/githost/api/repository-records answered 403",
        catalogue.error);
    assertEquals(RunStatus.SKIPPED.name(), steps.get("branches.sweep").status);
    assertEquals(RunStatus.SKIPPED.name(), steps.get("tags.sweep").status);
  }

  @Test
  void aMalformedCatalogueNamesNoRepositoryToTheBranchSweep() {
    peers.answer(CATALOGUE, FakePeers.Scripted.ok("not json"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    awaitClosed(id);

    // As before the move: a 200 the step cannot read is an empty iteration set, so the branch sweep
    // examines no repository and deletes nothing.
    Map<String, OpStep> steps = stepsOf(id);
    assertEquals(RunStatus.SUCCEEDED.name(), steps.get("repos.catalogue").status);
    assertEquals("0 repositories in the catalogue", steps.get("repos.catalogue").summary);
    assertEquals(0, json(peers.bodiesFor(BRANCHES).getFirst()).path("repositories").size());
  }

  @Test
  void thePinsGoToArtifactsVerbatimUnderTheFourNamesItReadsAndTheRetiredCiMember() {
    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    awaitClosed(id);

    JsonNode planBody = json(peers.bodiesFor(PLAN).getFirst());
    JsonNode pins = planBody.get("pins");
    assertEquals(
        "qits-ci", pins.get("deployments").get("pins").get(0).get("applicationName").asText());
    // qits-ci is retired (qits-3382): nothing is read for it, and its member is {} — a ladder naming
    // no daemon, which qits-artifacts reads as an answer that pins nothing. Absent, it would read as
    // an unanswered source and refuse the plan.
    assertEquals(JSON.createObjectNode(), pins.get("ciDaemon"));
    assertEquals(0, peers.callsTo(RETIRED_CI_PIN), "the retired qits-ci is never dialled");
    // The two consumption sources, and they are the ones no deployment and no release date can
    // stand in for: what a repository's main still references, and what a launch would pull.
    assertEquals(
        "eu.wohlben.qits:qits-blobstore",
        pins.get("dependencies").get("pins").get(0).get("name").asText());
    assertEquals(
        "qits-workspace-daemon",
        pins.get("dependencies").get("repositories").get(1).get("name").asText());
    // …and the two launch ones, which no other member can stand in for.
    assertEquals(
        "2026.903.120000",
        pins.get("workspaceLaunches").get("pins").get(0).get("version").asText());
    assertEquals(
        "refinement", pins.get("projectLaunches").get("pins").get(1).get("launches").asText());
    assertFalse(pins.has("configuredImages"), "qits-configuration holds no image pins (qits-1176)");
    assertEquals(5, pins.size());
    // The sweep is handed the same document, not a re-read of the peers.
    assertEquals(planBody, json(peers.bodiesFor(SWEEP).getFirst()));
  }

  @Test
  void aPinSourceThatAnsweredSomethingUnreadableFailsAndNothingDeletes() {
    // 200 with a body that is not JSON. Before qits-1175 the step SUCCEEDED and the member was simply
    // absent from the deleters' bodies; now it is a failed read, and the edges skip every deleter.
    peers.answer(PROJECT_LAUNCH_PINS, FakePeers.Scripted.status(200, "{\"pins\":[…truncated"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    OpRun run = awaitClosed(id);

    assertEquals(RunStatus.FAILED.name(), run.status);
    Map<String, OpStep> steps = stepsOf(id);
    assertEquals(RunStatus.FAILED.name(), steps.get("pins.projects").status);
    assertTrue(
        steps.get("pins.projects").error.contains("not JSON"), steps.get("pins.projects").error);
    assertNoDeleterWasCalled();
  }

  @Test
  void aTruncatedPinAnswerFailsItsStepAndNoStoreDeletesAnything() {
    // Run cd1c3349: maintenance's pin answer was cut off and read as "0 manifest pins across 0
    // repositories", SUCCEEDED. A cut-off pin answer is a FAILED read, and every deleter — in every
    // store, not only the registry — is skipped naming it.
    peers.answer(
        DEPENDENCY_PINS,
        FakePeers.Scripted.truncated("{\"generatedAt\":\"2026-10-10T20:55:56Z\",\"repositories\":["));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    OpRun run = awaitClosed(id);

    assertEquals(RunStatus.FAILED.name(), run.status);
    Map<String, OpStep> steps = stepsOf(id);
    OpStep pin = steps.get("pins.dependencies");
    assertEquals(RunStatus.FAILED.name(), pin.status);
    assertEquals(200, pin.httpStatus);
    assertTrue(pin.error.contains("parse limit"), pin.error);
    for (String deleter :
        List.of(
            "artifacts.plan",
            "artifacts.sweep",
            "containers.images",
            "containers.volumes",
            "containers.build-cache",
            "branches.sweep",
            "tags.sweep",
            "idp.service-clients")) {
      assertEquals(RunStatus.SKIPPED.name(), steps.get(deleter).status, deleter);
      assertEquals("skipped: pins.dependencies failed", steps.get(deleter).error, deleter);
    }
    assertNoDeleterWasCalled();
    // The reads still run: the other pins, the catalogue, the claims and the opening measurements.
    assertEquals(RunStatus.SUCCEEDED.name(), steps.get("pins.deployments").status);
    assertEquals(RunStatus.SUCCEEDED.name(), steps.get("repos.catalogue").status);
    assertEquals(RunStatus.SUCCEEDED.name(), steps.get("claims.idp-clients").status);
    assertEquals(RunStatus.SUCCEEDED.name(), steps.get("usage.before").status);
  }

  @Test
  void everyStepThatDeletesDependsOnEveryPinSource() {
    // The structural guard: a deleter added later without the pin edges fails here, not in a run.
    List<String> reads =
        List.of(
            "usage.before",
            "artifacts.usage.before",
            "pins.deployments",
            "pins.dependencies",
            "pins.workspaces",
            "pins.projects",
            "repos.catalogue",
            "claims.idp-clients",
            "pins.mirror-images",
            "artifacts.usage.after",
            "usage.after",
            // It deletes nothing (qits-2703): a removal ticket asks a person to delete a
            // declaration. Its edgelessness is asserted in its own test.
            "toggles.retirement");
    // mirror.sweep deletes WITHOUT a pin edge, and on purpose (qits-2253): its tags are guarded by
    // the image pins, and a sweep sent without them keeps qits-mirror's own window rule — the
    // mirror's fail-safe, not this run's. Its edgelessness is asserted in its own test.
    List<String> ownFailSafe = List.of("mirror.sweep");
    List<String> pins = List.of(PIN_EDGES.split(","));
    process.steps().stream()
        .filter(step -> !reads.contains(step.id()) && !ownFailSafe.contains(step.id()))
        .forEach(
            step ->
                assertTrue(
                    step.dependsOn().containsAll(pins),
                    step.id() + " deletes without every pin edge: " + step.dependsOn()));
  }

  @Test
  void anEffectiveLaunchPinNobodyCouldReadStopsEveryDeleter() {
    // The same fail-closed shape as the dependency read, and it is asserted separately because the
    // two effective sources ride peers that ALREADY had steps here: qits-workspaces is the branch
    // sweep's peer.
    peers.answer(
        WORKSPACE_LAUNCH_PINS, FakePeers.Scripted.unreachable("qits-workspaces: no route"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    OpRun run = awaitClosed(id);

    assertEquals(RunStatus.FAILED.name(), run.status);
    Map<String, OpStep> steps = stepsOf(id);
    assertEquals(RunStatus.FAILED.name(), steps.get("pins.workspaces").status);
    assertEquals(RunStatus.SKIPPED.name(), steps.get("artifacts.plan").status);
    assertEquals("skipped: pins.workspaces failed", steps.get("artifacts.plan").error);
    assertEquals(RunStatus.SKIPPED.name(), steps.get("artifacts.sweep").status);
    assertTrue(peers.bodiesFor(PLAN).isEmpty(), "no plan may be asked for without every pin source");
    // tags.sweep carries all four pin edges too, so the same broken source skips it.
    assertEquals(RunStatus.SKIPPED.name(), steps.get("tags.sweep").status);
    assertEquals("skipped: pins.workspaces failed", steps.get("tags.sweep").error);
    assertTrue(peers.bodiesFor(TAGS).isEmpty(), "no tag may be decommissioned without every pin source");

    assertEquals(RunStatus.SUCCEEDED.name(), steps.get("pins.projects").status);
    // …and since qits-1175 every other deleter too: one unread pin source deletes nothing anywhere.
    assertEquals(RunStatus.SKIPPED.name(), steps.get("containers.images").status);
    assertEquals(RunStatus.SKIPPED.name(), steps.get("branches.sweep").status);
    assertEquals(RunStatus.SKIPPED.name(), steps.get("containers.build-cache").status);
    assertNoDeleterWasCalled();
  }

  @Test
  void theImageKeepSetIsEveryDeploymentPinAsALocalTagPlusTheConfiguredPrefixes() {
    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    awaitClosed(id);

    JsonNode body = json(peers.bodiesFor(IMAGES).getFirst());
    assertFalse(body.get("dryRun").asBoolean());
    assertEquals("PT6H", body.get("minAge").asText());
    assertEquals(
        List.of("qits/qits-ci:aaa111", "qits/qits-ci:bbb222", "qits/qits-gateway:ccc333"),
        texts(body.get("keep")));
    assertEquals(
        List.of("qits/build-images/", "qits/graalvmce-musl-builder"),
        texts(body.get("keepPrefixes")));

    JsonNode volumes = json(peers.bodiesFor(VOLUMES).getFirst());
    assertEquals("PT24H", volumes.get("minAge").asText());
    JsonNode cache = json(peers.bodiesFor(BUILD_CACHE).getFirst());
    // TWO BUDGETS, and the second is the point: a buildx_buildkit_* container is a bootstrap-time
    // cache, so it is pruned to near-nothing while the host's warm cache is kept. One number for
    // both left a 13.7 GB bootstrap builder untouched every night.
    assertEquals(10737418240L, cache.get("keepStorageBytes").asLong());
    assertEquals(1073741824L, cache.get("builderKeepStorageBytes").asLong());
  }

  @Test
  void aDryRunCallsEveryPeerWithItsOwnFlagAndSkipsTheSweepThatDeletes() {
    UUID id = executor.start("gc", RunTrigger.MANUAL, true);
    OpRun run = awaitClosed(id);

    // A skipped step does not fail a run.
    assertEquals(RunStatus.SUCCEEDED.name(), run.status);
    assertTrue(run.dryRun);

    Map<String, OpStep> steps = stepsOf(id);
    assertEquals(RunStatus.SKIPPED.name(), steps.get("artifacts.sweep").status);
    assertEquals("dry run", steps.get("artifacts.sweep").error);
    assertNull(steps.get("artifacts.sweep").requestUrl);
    assertTrue(peers.bodiesFor(SWEEP).isEmpty(), "a dry run must not call the sweep");

    // Everything else still runs, and every peer that can plan is told to plan.
    assertEquals(RunStatus.SUCCEEDED.name(), steps.get("artifacts.plan").status);
    assertTrue(json(peers.bodiesFor(IMAGES).getFirst()).get("dryRun").asBoolean());
    assertTrue(json(peers.bodiesFor(VOLUMES).getFirst()).get("dryRun").asBoolean());
    assertTrue(json(peers.bodiesFor(BUILD_CACHE).getFirst()).get("dryRun").asBoolean());
    // THE BRANCH SWEEP IS NOT WITHHELD: qits-workspaces has a real dry mode, so the flag travels
    // in the body and the projection carries exactly the fields the sweep judges by.
    JsonNode branches = json(peers.bodiesFor(BRANCHES).getFirst());
    assertTrue(branches.get("dryRun").asBoolean());
    assertEquals("r-1", branches.get("repositories").get(0).get("id").asText());
    assertEquals("main", branches.get("repositories").get(0).get("mainBranch").asText());
    // release/ is a release request's fold, which qits-projects deletes itself (qits-1167).
    assertEquals(List.of("environment/", "release/"), texts(branches.get("keepPrefixes")));
    // AND THE MEASUREMENT STILL HAPPENS. usage.after depends on the sweep, but a POLICY skip is
    // not a failure: the run did exactly what it was asked, so nothing after it has a reason not to
    // run. The live dry run that reported "skipped: artifacts.sweep failed" here — with all nine
    // calls answering 200 — is what this line exists for.
    assertEquals(RunStatus.SUCCEEDED.name(), steps.get("usage.after").status);
    assertEquals(200, steps.get("usage.after").httpStatus);
    assertNull(steps.get("usage.after").error);
    // …and so does the registry's closing measurement, which hangs off the withheld step alone.
    assertEquals(RunStatus.SUCCEEDED.name(), steps.get("artifacts.usage.after").status);
    // TAGS.SWEEP IS NOT WITHHELD EITHER, the same reasoning: the githost judges identically on a
    // dry run and deletes nothing.
    assertEquals(RunStatus.SUCCEEDED.name(), steps.get("tags.sweep").status);
    assertTrue(json(peers.bodiesFor(TAGS).getFirst()).get("dryRun").asBoolean());
    // NOR IS THE SERVICE-CLIENT SWEEP: qits-idp honours dryRun itself, so a dry night still reports
    // which clients it would have removed.
    assertEquals(RunStatus.SUCCEEDED.name(), steps.get("idp.service-clients").status);
    assertTrue(json(peers.bodiesFor(SERVICE_CLIENTS).getFirst()).get("dryRun").asBoolean());
    // NOR IS THE RETIREMENT RUN (qits-2703): qits-toggles answers what it would file.
    assertEquals(RunStatus.SUCCEEDED.name(), steps.get("toggles.retirement").status);
    assertTrue(peers.bodiesFor(RETIREMENT).isEmpty(), "a dry gc run never asks for a real one");
  }

  @Test
  void anUnreadablePinSetStopsEveryDeleterAndNoRead() {
    peers.answer(
        DEPLOYMENT_PINS, FakePeers.Scripted.unreachable("qits-platform-deployments: no route"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    OpRun run = awaitClosed(id);

    assertEquals(RunStatus.FAILED.name(), run.status);
    Map<String, OpStep> steps = stepsOf(id);
    assertEquals(RunStatus.FAILED.name(), steps.get("pins.deployments").status);
    assertTrue(steps.get("pins.deployments").error.contains("no route"));

    // FAIL-CLOSED: nothing deletes against a keep-set that could not be read.
    assertEquals(RunStatus.SKIPPED.name(), steps.get("artifacts.plan").status);
    assertEquals("skipped: pins.deployments failed", steps.get("artifacts.plan").error);
    assertEquals(RunStatus.SKIPPED.name(), steps.get("artifacts.sweep").status);
    assertEquals("skipped: pins.deployments failed", steps.get("artifacts.sweep").error);
    assertEquals(RunStatus.SKIPPED.name(), steps.get("containers.images").status);
    assertEquals(RunStatus.SKIPPED.name(), steps.get("tags.sweep").status);
    assertEquals("skipped: pins.deployments failed", steps.get("tags.sweep").error);
    assertTrue(peers.bodiesFor(PLAN).isEmpty(), "no plan may be asked for without pins");
    assertTrue(peers.bodiesFor(IMAGES).isEmpty(), "no image may be swept without pins");
    assertTrue(peers.bodiesFor(TAGS).isEmpty(), "no tag may be decommissioned without pins");

    // SINCE qits-1175 THE PRUNES WAIT TOO. They need no keep-set of their own, but a run with any pin
    // source unread deletes nothing in any store. The reads still run.
    assertEquals(RunStatus.SUCCEEDED.name(), steps.get("usage.before").status);
    assertEquals(RunStatus.SKIPPED.name(), steps.get("containers.volumes").status);
    assertEquals(RunStatus.SKIPPED.name(), steps.get("containers.build-cache").status);
    assertNoDeleterWasCalled();

    // usage.after DOES cascade here, and the difference from the dry-run case is the whole point:
    // the steps it depends on were skipped BY A FAILURE, so an "after" figure would be
    // measuring a run that could not happen rather than one that chose not to.
    assertEquals(RunStatus.SKIPPED.name(), steps.get("usage.after").status);
    // The registry's own opening measurement needs no pin either, so the run still records what the
    // store held — which is the figure the whole second plane exists for.
    assertEquals(RunStatus.SUCCEEDED.name(), steps.get("artifacts.usage.before").status);
    assertEquals(RunStatus.SKIPPED.name(), steps.get("artifacts.usage.after").status);
  }

  @Test
  void aDependencyPinNobodyCouldReadStopsEveryDeleter() {
    // qits-platform-maintenance says what repositories' mains still reference. Its keep-set is the
    // registry's, but since qits-1175 an unread pin source stops every deleter, the host's included.
    peers.answer(
        DEPENDENCY_PINS, FakePeers.Scripted.unreachable("qits-platform-maintenance: no route"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    OpRun run = awaitClosed(id);

    assertEquals(RunStatus.FAILED.name(), run.status);
    Map<String, OpStep> steps = stepsOf(id);
    assertEquals(RunStatus.FAILED.name(), steps.get("pins.dependencies").status);
    assertEquals(RunStatus.SKIPPED.name(), steps.get("artifacts.plan").status);
    assertEquals("skipped: pins.dependencies failed", steps.get("artifacts.plan").error);
    assertEquals(RunStatus.SKIPPED.name(), steps.get("artifacts.sweep").status);
    assertEquals("skipped: pins.dependencies failed", steps.get("artifacts.sweep").error);
    assertTrue(peers.bodiesFor(PLAN).isEmpty(), "no plan may be asked for without every pin source");
    assertEquals(RunStatus.SKIPPED.name(), steps.get("tags.sweep").status);
    assertEquals("skipped: pins.dependencies failed", steps.get("tags.sweep").error);

    assertEquals(RunStatus.SUCCEEDED.name(), steps.get("pins.projects").status);
    assertEquals(RunStatus.SKIPPED.name(), steps.get("containers.images").status);
    assertEquals(RunStatus.SKIPPED.name(), steps.get("containers.build-cache").status);
    assertNoDeleterWasCalled();
  }

  private static final String NOT_COMPLETE =
      "{\"message\":\"the pin set is not complete yet; the next read answers once it is\"}";

  /** The shipped attempt count: the suite's config moves only the delay, to zero. */
  private static final int ATTEMPTS = 6;

  @Test
  void aPinReadThatAnswers503IsAskedAgainAndTheRunDeletesOnceItHeals() {
    // qits-1733: maintenance answers 503 for the seconds its pin set heals. Read once, that window
    // was a FAILED run; asked again, it is a pin set like any other and the deleters run.
    peers.answerInSequence(
        DEPENDENCY_PINS,
        FakePeers.Scripted.status(503, NOT_COMPLETE),
        FakePeers.Scripted.ok("{\"repositories\":[],\"pins\":[]}"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    OpRun run = awaitClosed(id);

    assertEquals(RunStatus.SUCCEEDED.name(), run.status, run.summary);
    assertEquals(2, peers.callsTo(DEPENDENCY_PINS), "the 503 was asked again, once");
    Map<String, OpStep> steps = stepsOf(id);
    OpStep pin = steps.get("pins.dependencies");
    assertEquals(RunStatus.SUCCEEDED.name(), pin.status);
    // The row is the last read's.
    assertEquals(200, pin.httpStatus);
    assertTrue(pin.summary.endsWith("(after 2 attempts)"), pin.summary);
    for (String path : DELETERS) {
      assertEquals(1, peers.callsTo(path), path + " runs once the pin read healed");
    }
  }

  @Test
  void aPinReadThatAnswers503EveryTimeFailsAfterEveryAttemptAndNothingDeletes() {
    peers.answer(DEPENDENCY_PINS, FakePeers.Scripted.status(503, NOT_COMPLETE));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    OpRun run = awaitClosed(id);

    assertEquals(RunStatus.FAILED.name(), run.status);
    assertEquals(ATTEMPTS, peers.callsTo(DEPENDENCY_PINS), "asked exactly the configured times");
    Map<String, OpStep> steps = stepsOf(id);
    OpStep pin = steps.get("pins.dependencies");
    assertEquals(RunStatus.FAILED.name(), pin.status);
    assertEquals(503, pin.httpStatus);
    assertTrue(pin.error.contains("/maintenance/api/pins answered 503"), pin.error);
    assertTrue(pin.error.endsWith("(" + ATTEMPTS + " attempts, 0s apart)"), pin.error);
    assertTrue(pin.responseBody.contains("not complete yet"), pin.responseBody);
    assertEquals("skipped: pins.dependencies failed", steps.get("artifacts.plan").error);
    assertEquals("skipped: pins.dependencies failed", steps.get("tags.sweep").error);
    assertNoDeleterWasCalled();
  }

  @Test
  void aPinReadThatAnswersAnythingButA503FailsOnTheFirstRead() {
    // A 500 is an answer about the peer, not about a moment: no second ask, fail-closed at once.
    peers.answer(DEPENDENCY_PINS, FakePeers.Scripted.status(500, "{\"message\":\"boom\"}"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    OpRun run = awaitClosed(id);

    assertEquals(RunStatus.FAILED.name(), run.status);
    assertEquals(1, peers.callsTo(DEPENDENCY_PINS), "a 500 is not asked again");
    OpStep pin = stepsOf(id).get("pins.dependencies");
    assertEquals(RunStatus.FAILED.name(), pin.status);
    assertTrue(pin.error.endsWith("answered 500"), pin.error);
    assertNoDeleterWasCalled();
  }

  @Test
  void anUnreachablePinPeerIsNotAskedAgainEither() {
    peers.answer(DEPLOYMENT_PINS, FakePeers.Scripted.unreachable("qits-deployments: no route"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    awaitClosed(id);

    assertEquals(1, peers.callsTo(DEPLOYMENT_PINS), "a transport error is not asked again");
    assertNoDeleterWasCalled();
  }

  @Test
  void aPeerThatRefusesTheCallIsAFailedStepNamingTheStatus() {
    peers.answer(PLAN, FakePeers.Scripted.status(401, "{\"message\":\"unauthorized\"}"));

    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    OpRun run = awaitClosed(id);

    assertEquals(RunStatus.FAILED.name(), run.status);
    Map<String, OpStep> steps = stepsOf(id);
    assertEquals(RunStatus.FAILED.name(), steps.get("artifacts.plan").status);
    assertEquals(401, steps.get("artifacts.plan").httpStatus);
    assertTrue(steps.get("artifacts.plan").error.endsWith("answered 401"), steps.get("artifacts.plan").error);
    // The refusal's body is kept, because it usually says which audience was expected.
    assertTrue(steps.get("artifacts.plan").responseBody.contains("unauthorized"));
    assertEquals(RunStatus.SKIPPED.name(), steps.get("artifacts.sweep").status);
    assertEquals("skipped: artifacts.plan failed", steps.get("artifacts.sweep").error);
  }

  // --- an artifacts answer that reports its own failure (qits-3560) -------------------------------

  private static final String CLEAN_SWEEP_FIGURES =
      "\"sweep\":{\"blobsUnlinked\":91,\"bytesReclaimed\":17800000000}";

  /** Runs a real gc pass with this sweep answer and returns the closed run. */
  private UUID runWithSweepAnswer(String body) {
    peers.answer(SWEEP, FakePeers.Scripted.ok(body));
    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    awaitClosed(id);
    return id;
  }

  @Test
  void anArtifactsSweepThatAbortedIsAFailedStepAndAFailedRun() {
    UUID id =
        runWithSweepAnswer(
            "{\"aborted\":\"the run was aborted before anything was deleted: pins unread\","
                + "\"types\":[{\"type\":\"docs\",\"error\":\"the run was aborted\"}],"
                + "\"sweep\":{\"blobsUnlinked\":0,\"bytesReclaimed\":0}}");
    nextPoll();
    assertEquals(RunStatus.FAILED.name(), runs.run(id).orElseThrow().status);
    OpStep sweep = step(id, "artifacts.sweep");
    assertEquals(RunStatus.FAILED.name(), sweep.status);
    assertTrue(
        sweep.error.endsWith(
            SWEEP
                + " answered 200 and reported: aborted: the run was aborted before anything was"
                + " deleted: pins unread"),
        sweep.error);
  }

  @Test
  void anArtifactsSweepWithATypeThatRefusedIsAFailedStep() {
    UUID id =
        runWithSweepAnswer(
            "{\"aborted\":null,\"types\":[{\"type\":\"docs\",\"error\":null},"
                + "{\"type\":\"ci-screenshots\",\"error\":\"IllegalStateException: stub\"}],"
                + CLEAN_SWEEP_FIGURES
                + "}");
    OpStep sweep = step(id, "artifacts.sweep");
    assertEquals(RunStatus.FAILED.name(), sweep.status);
    assertTrue(sweep.error.endsWith("and reported: 1 type refused (ci-screenshots)"), sweep.error);
    assertEquals(
        "91 blobs unlinked, 17.8 GB reclaimed; 1 type refused (ci-screenshots)", sweep.summary);
  }

  @Test
  void anArtifactsSweepThatRepairedABrokenItemIsAFailedStep() {
    UUID id =
        runWithSweepAnswer(
            "{\"aborted\":null,\"types\":[{\"type\":\"maven-packages\",\"error\":null}],"
                + CLEAN_SWEEP_FIGURES
                + ",\"warnings\":[{\"type\":\"maven-packages\",\"repository\":\"maven\","
                + "\"identity\":\"g:a:1\",\"problem\":\"its pom could not be read\","
                + "\"action\":\"kept\"}]}");
    nextPoll();
    assertEquals(RunStatus.FAILED.name(), runs.run(id).orElseThrow().status);
    OpStep sweep = step(id, "artifacts.sweep");
    assertEquals(RunStatus.FAILED.name(), sweep.status);
    assertTrue(sweep.error.endsWith("and reported: 1 warning: maven-packages g:a:1"), sweep.error);
  }

  @Test
  void anArtifactsSweepWithNoTypeErrorAndNoWarningsSucceeds() {
    UUID id =
        runWithSweepAnswer(
            "{\"aborted\":null,\"types\":[{\"type\":\"docs\",\"error\":null}],"
                + CLEAN_SWEEP_FIGURES
                + ",\"warnings\":[]}");
    OpStep sweep = step(id, "artifacts.sweep");
    assertEquals(RunStatus.SUCCEEDED.name(), sweep.status);
    assertEquals("91 blobs unlinked, 17.8 GB reclaimed", sweep.summary);
  }

  private static final String PLAN_WITH_A_WARNING =
      "{\"summary\":{\"executable\":true,\"identitiesCondemned\":128,"
          + "\"reclaimable\":\"19.3 GB\"},"
          + "\"warnings\":[{\"type\":\"go-modules\",\"identity\":\"m@v1.0.0\"}]}";

  @Test
  void aDryRehearsalFailsThePlanOnItsWarnings() {
    peers.answer(PLAN, FakePeers.Scripted.ok(PLAN_WITH_A_WARNING));
    UUID id = executor.start("gc", RunTrigger.MANUAL, true);
    awaitClosed(id);
    OpStep plan = step(id, "artifacts.plan");
    assertEquals(RunStatus.FAILED.name(), plan.status);
    assertTrue(plan.error.endsWith("and reported: 1 warning: go-modules m@v1.0.0"), plan.error);
    assertEquals(0, peers.callsTo(SWEEP));
  }

  @Test
  void aRealRunDoesNotFailThePlanOnItsWarningsSoTheSweepStillRepairs() {
    peers.answer(PLAN, FakePeers.Scripted.ok(PLAN_WITH_A_WARNING));
    UUID id = executor.start("gc", RunTrigger.MANUAL, false);
    awaitClosed(id);
    OpStep plan = step(id, "artifacts.plan");
    assertEquals(RunStatus.SUCCEEDED.name(), plan.status);
    assertEquals(
        "128 identities, 19.3 GB reclaimable, executable=true; 1 warning: go-modules m@v1.0.0",
        plan.summary);
    assertEquals(1, peers.callsTo(SWEEP));
  }
}
