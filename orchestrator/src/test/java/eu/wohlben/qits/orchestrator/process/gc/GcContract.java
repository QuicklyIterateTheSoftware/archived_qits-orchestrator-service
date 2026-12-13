package eu.wohlben.qits.orchestrator.process.gc;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;
import eu.wohlben.qits.orchestrator.peer.ContractPeers;
import eu.wohlben.qits.orchestrator.peer.FakePeers;
import eu.wohlben.qits.orchestrator.peer.PeerClient;
import eu.wohlben.qits.orchestrator.peer.PeerExchange;
import eu.wohlben.qits.orchestrator.peer.PeerTarget;
import eu.wohlben.qits.orchestrator.process.RunContext;
import eu.wohlben.qits.orchestrator.process.StepDefinition;
import eu.wohlben.qits.orchestrator.process.StepResult;
import eu.wohlben.qits.orchestrator.run.RunStatus;
import eu.wohlben.qits.pact.consumer.ConsumerPact;
import eu.wohlben.qits.pact.consumer.GoldenInteraction;
import eu.wohlben.qits.pact.consumer.GoldenMasters;
import eu.wohlben.qits.pact.consumer.GoldenMasters.Operation;
import eu.wohlben.qits.pact.consumer.ProviderStateMissing;
import eu.wohlben.qits.pact.consumer.Trigger;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;

/**
 * <b>What the gc process asks its peers, and what it reads from each answer</b> (ticket qits-1149,
 * epic qits-546): one {@link ConsumerPact} per peer, built with qits-pact-consumer from that peer's
 * published golden masters, and the table {@code GcConsumerPactTest}, {@code IdpTokenMintPactTest}
 * and {@code GcCallCoverageTest} are all built from. The qits-idp pact also carries the two reads
 * the service's quarkus-oidc tenant makes at startup ({@link #TENANT_READS}, qits-708).
 *
 * <p><b>One row per call.</b> Every call is a step of {@link GcProcess}; the trigger named is the
 * nightly {@code GcSchedule.onSchedule}. A manual {@code POST /processes/gc/runs} and the {@code
 * DeploymentActive} trigger run the identical steps, so they would only repeat each interaction.
 * {@code usage.before}/{@code usage.after} and the two {@code artifacts.usage.*} steps are one call
 * each, made twice in a run: one row each.
 *
 * <p><b>{@code consumes} is what this service reads</b>: the fields {@link GcSummaries} turns into
 * the step's line, and the fields a later step's request is built from ({@code pins[].shas} for the
 * image keep-set, {@code repositories[].id} for the branch sweep, {@code claims[]} for qits-idp). A
 * pin answer is also forwarded WHOLE to qits-artifacts and the githost: that
 * part is a contract between the pin source and its reader, not this service's, so it is not bound
 * here.
 *
 * <p><b>The request is the provider's recording</b>, values exact. A row's {@link Arrange} is what
 * makes the step send exactly that: the earlier steps' answers the body is built from, taken from
 * the recorded request, and — where the recording was made under another setting than the one
 * shipped — that setting.
 */
final class GcContract {

  private static final ObjectMapper JSON = new ObjectMapper();

  /** This repository, as every pact names its consumer. */
  static final String CONSUMER = "qits-orchestrator-service";

  /** The trigger every gc row is reached from. */
  static final Trigger NIGHTLY = Trigger.schedule("GcSchedule.onSchedule");

  /** What a row needs in place before its step sends the recorded request. */
  @FunctionalInterface
  interface Arrange {
    /**
     * @param recorded the recorded request body, every {@code {param}} its example; null for a GET
     */
    void apply(JsonNode recorded, GcConfig config, RunContext context);
  }

  private static final Arrange NOTHING = (recorded, config, context) -> {};

  /**
   * One call.
   *
   * @param target the {@link PeerTarget} the step calls
   * @param stepId the {@link GcProcess} step that makes the call
   */
  record Row(String target, String stepId, GoldenInteraction interaction, Arrange arrange) {}

  /** The state in which the artifacts sweep answers 200 with {@code aborted} set. */
  static final String ABORTED_SWEEP = "a registry handed a pin it cannot file";

  /**
   * The status the step ends in for a row: FAILED for a 200 that reports its own failure (ticket
   * qits-3560), SUCCEEDED for every other row.
   */
  static RunStatus expected(Row row) {
    return row.stepId().equals(GcProcess.ARTIFACTS_SWEEP)
            && row.interaction().state().equals(ABORTED_SWEEP)
        ? RunStatus.FAILED
        : RunStatus.SUCCEEDED;
  }

  // --- the peers ---------------------------------------------------------------------------------

  static final GoldenMasters CONTAINERS =
      GoldenMasters.of("qits-containers-service", "qits-containers");
  static final GoldenMasters ARTIFACTS = GoldenMasters.of("qits-artifacts-goservice", "qits-artifacts");
  static final GoldenMasters DEPLOYMENTS =
      GoldenMasters.of("qits-deployments-service", "qits-deployments");
  static final GoldenMasters MAINTENANCE =
      GoldenMasters.of("qits-maintenance-service", "qits-maintenance");
  static final GoldenMasters WORKSPACES =
      GoldenMasters.of("qits-workspaces-goservice", "qits-workspaces");
  static final GoldenMasters PROJECTS = GoldenMasters.of("qits-projects-service", "qits-projects");
  static final GoldenMasters GITHOST = GoldenMasters.of("qits-githost-goservice", "qits-githost");
  static final GoldenMasters IDP = GoldenMasters.of("qits-idp-service", "qits-idp");
  static final GoldenMasters MIRROR = GoldenMasters.of("qits-mirror-service", "qits-mirror");
  static final GoldenMasters TOGGLES = GoldenMasters.of("qits-toggles-service", "qits-toggles");

  /** The peer each {@link PeerTarget} is. */
  static final Map<String, GoldenMasters> PEERS =
      Map.ofEntries(
          Map.entry(PeerTarget.CONTAINERS, CONTAINERS),
          Map.entry(PeerTarget.ARTIFACTS, ARTIFACTS),
          Map.entry(PeerTarget.DEPLOYMENTS, DEPLOYMENTS),
          Map.entry(PeerTarget.MAINTENANCE, MAINTENANCE),
          Map.entry(PeerTarget.WORKSPACES, WORKSPACES),
          Map.entry(PeerTarget.PROJECTS, PROJECTS),
          Map.entry(PeerTarget.GITHOST, GITHOST),
          Map.entry(PeerTarget.IDP, IDP),
          Map.entry(PeerTarget.MIRROR, MIRROR),
          Map.entry(PeerTarget.TOGGLES, TOGGLES));

  // --- the rows ----------------------------------------------------------------------------------

  private static final String RECLAIMABLE_HOST = "a host with reclaimable storage";
  private static final String UNPINNED_REGISTRY = "a registry with unpinned identities";

  static final List<Row> ROWS =
      List.of(
          // qits-containers-service
          row(PeerTarget.CONTAINERS, GcProcess.USAGE_BEFORE, RECLAIMABLE_HOST, "getGcUsage", NOTHING,
              "images.sizeBytes", "images.reclaimableBytes", "buildCache.sizeBytes"),
          row(PeerTarget.CONTAINERS, GcProcess.CONTAINERS_IMAGES, RECLAIMABLE_HOST, "collectImages",
              GcContract::deploymentPinsFromKeep, "removed[]", "bytesReclaimed", "kept[]"),
          row(PeerTarget.CONTAINERS, GcProcess.CONTAINERS_VOLUMES, RECLAIMABLE_HOST,
              "collectVolumes", NOTHING, "removed[]", "kept[]", "examined", "removedByReason",
              "keptByReason"),
          row(PeerTarget.CONTAINERS, GcProcess.CONTAINERS_BUILD_CACHE, RECLAIMABLE_HOST,
              "pruneBuildCache", NOTHING, "host.reclaimedBytes", "builders[].reclaimedBytes"),
          // qits-artifacts-goservice
          row(PeerTarget.ARTIFACTS, GcProcess.ARTIFACTS_USAGE_BEFORE, "a registry store with content",
              "getStoreSummary", NOTHING,
              "diskTotalBytes", "ociUnionBytes", "docsBytes", "sbomBytes"),
          row(PeerTarget.ARTIFACTS, GcProcess.ARTIFACTS_PLAN, UNPINNED_REGISTRY,
              "planGcWithSuppliedPins", GcContract::pinsFromBody,
              "summary.identitiesCondemned", "summary.reclaimable", "summary.reclaimableBytes",
              "summary.executable"),
          row(PeerTarget.ARTIFACTS, GcProcess.ARTIFACTS_SWEEP, UNPINNED_REGISTRY, "sweepGc",
              GcContract::pinsFromBody, "sweep.blobsUnlinked", "sweep.bytesReclaimed"),
          // The fail-closed abort: a pin source the sweep could not file. {@code aborted} is the
          // only field GcSummaries#artifactsSweep reads once it is set, sweep section or not. The
          // step is FAILED on it (qits-3560): see expected(Row).
          row(PeerTarget.ARTIFACTS, GcProcess.ARTIFACTS_SWEEP,
              ABORTED_SWEEP, "sweepGc", GcContract::pinsFromBody,
              "aborted"),
          // qits-deployments-service
          row(PeerTarget.DEPLOYMENTS, GcProcess.PINS_DEPLOYMENTS,
              "an application serving with a rollback version", "listPins", NOTHING,
              "pins[].applicationName", "pins[].shas"),
          row(PeerTarget.DEPLOYMENTS, GcProcess.CLAIMS_IDP_CLIENTS,
              "an application holding a service client", "listIdpClientClaims", NOTHING,
              "claims[].clientId", "claims[].applicationName"),
          // qits-maintenance-service
          row(PeerTarget.MAINTENANCE, GcProcess.PINS_DEPENDENCIES, "manifests that pin artifacts",
              "listDependencyPins", NOTHING, "pins[]", "repositories[]"),
          // The mirror's image pins (qits-2253): a bare array, read for its presence and size alone
          // (GcSummaries#mirrorImagePins) and forwarded WHOLE to qits-mirror, so no field of a row
          // is this service's to bind, and anyLength("$") because how many images the estate's
          // manifests pin today is no contract either side means to hold.
          new Row(
              PeerTarget.MAINTENANCE,
              GcProcess.PINS_MIRROR_IMAGES,
              GoldenInteraction.of(NIGHTLY, "manifests that pin artifacts", "listImagePins")
                  .consumes("[]")
                  .anyLength("$"),
              NOTHING),
          // qits-workspaces-goservice. anyLength("pins"): this service reads no field of a pin, only
          // the array's presence (GcSummaries#workspaceLaunchPins counts it for the step's line, and
          // the whole answer rides to qits-artifacts verbatim — see pinsFromBody). Pinning the count
          // would bind this consumer to how many image kinds qits-workspaces happens to launch today
          // — qits-1532 drops its runner row from this very answer — which is not a contract either
          // side means to hold.
          new Row(
              PeerTarget.WORKSPACES,
              GcProcess.PINS_WORKSPACES,
              GoldenInteraction.of(NIGHTLY, "a configured workspace image", "listLaunchPins")
                  .consumes("pins[]")
                  .anyLength("pins"),
              NOTHING),
          row(PeerTarget.WORKSPACES, GcProcess.BRANCHES_SWEEP, "repositories with merged branches",
              "sweepBranches", GcContract::catalogueFromBody,
              "removed[]", "branchesExamined", "repositoriesExamined", "errors[]", "dryRun"),
          // qits-projects-service
          row(PeerTarget.PROJECTS, GcProcess.PINS_PROJECTS, "an agent launch image in use",
              "listLaunchPins", NOTHING, "pins[]"),
          // qits-githost-goservice: the repository catalogue, the githost's rows since it owns
          // them (qits-3387). A row's name and main branch may be null while it is not named yet.
          row(PeerTarget.GITHOST, GcProcess.REPOS_CATALOGUE, "a project with repository rows",
              "listRepositoryRecords", NOTHING,
              "repositories[].id", "repositories[].name", "repositories[].mainBranch"),
          // The tag sweep, the githost's since qits-projects stopped serving its door (qits-3841).
          // Recorded on a dry run with every pin source empty, so the row runs the step dry and
          // seeds the five pins from the recorded body.
          row(PeerTarget.GITHOST, GcProcess.TAGS_SWEEP, "a repository with release tags",
              "collectTags", GcContract::pinsFromBody,
              "deleted[].host", "deleted[].twin", "repositories", "errors[]", "dryRun",
              "kept.newest", "kept.pinnedVersion", "kept.gitlink", "kept.inFlight", "kept.young"),
          // qits-idp-service. The GC door is called, like every peer, with this service's own
          // BEARER (PeerClient sends `Authorization: Bearer <PeerTokens' token>`), which that door
          // alone accepts for a qits:system service client: the state is the one judged by the
          // caller's bearer, its `authorization` bound as a provider-state generator, and the test
          // hands the token it carries to PeerTokens (#bearer).
          new Row(
              PeerTarget.IDP,
              GcProcess.IDP_SERVICE_CLIENTS,
              GoldenInteraction.of(
                      NIGHTLY,
                      "a service client nothing claims, calling with its bearer",
                      "collectServiceClients")
                  .header("Authorization", "{authorization}")
                  .consumes(
                      "dryRun", "removed[].clientId", "kept[]", "keptCounts.claimed",
                      "keptCounts.grace", "keptCounts.caller"),
              GcContract::claimsFromBody),
          // qits-mirror-service (qits-2253). Recorded on a dry run, so the row runs the step dry
          // (#run reads the flag off the recorded request); the pins are the recorded body's.
          // anyLength("types"): GcSummaries#mirrorSweep sums whatever cache types the mirror reports,
          // and how many it has today is not a contract — a fourth type must not break this pact.
          new Row(
              PeerTarget.MIRROR,
              GcProcess.MIRROR_SWEEP,
              GoldenInteraction.of(
                      NIGHTLY, "a mirror holding a pinned and an unpinned tag", "sweepGc")
                  .consumes(
                      "dryRun", "pins.supplied", "pins.images", "types[].type",
                      "types[].condemned", "types[].deleted", "types[].kept", "types[].pinned",
                      "types[].errors[]", "types[].failure", "blobs.reclaimable",
                      "blobs.reclaimableBytes", "blobs.unlinked", "blobs.reclaimedBytes")
                  .anyLength("types"),
              GcContract::mirrorPinsFromBody),
          // qits-toggles-service (epic qits-2542, qits-2703). Called, like every peer, with this
          // service's own bearer, which the door accepts for a qits:system service client: the
          // state's `authorization` bound as a provider-state generator, as qits-idp's row does.
          // Recorded as a REAL run with no query, which is exactly what a real gc run sends; a dry
          // gc run adds ?dryRun=true, which no recording carries, so the dry call is not pacted
          // (GcProcessTest holds the flag). anyLength("filed"): how many toggles are due tonight is
          // qits-toggles' decision and no contract either side means to hold. The other four lists
          // are EMPTY in the recording, which an anyLength matcher cannot be built from (it needs an
          // element to take its template from), so the pact holds them as recorded: GcSummaries only
          // counts them, and qits-toggles answers this state with them empty.
          new Row(
              PeerTarget.TOGGLES,
              GcProcess.TOGGLES_RETIREMENT,
              GoldenInteraction.of(
                      NIGHTLY,
                      "a toggle no deployed pact has used for three days, asked by a service",
                      "runToggleRetirement")
                  .header("Authorization", "{authorization}")
                  .consumes(
                      "dryRun", "used[]", "filed[].slug", "filed[].ticket", "kept[]",
                      "dropped[]", "failed[]")
                  .anyLength("filed"),
              NOTHING));

  /**
   * The call a row makes, as {@code "<target> <METHOD> <path>"}, for a row whose operation the
   * PINNED golden masters do not record yet — so {@code GcCallCoverageTest} can still hold the gc
   * pass to it. Such a row is in {@link #ROWS} all the same: {@link ConsumerPact#recorded()} leaves
   * it out of the pact file, {@code GcConsumerPactTest} reports it skipped with what it needs, and
   * the pin bump that brings the recording in is what switches it on — from then the committed pact
   * fails its comparison until it is rewritten with {@code -Dgolden.update=true}. Once recorded, the
   * entry here must still agree with the recording, so it can stay.
   *
   * <p>Both entries are ticket qits-2253's: qits-maintenance's {@code listImagePins} and qits-mirror's
   * {@code sweepGc} were recorded after the versions {@code qits.maintenance-golden-masters.version}
   * and {@code qits.mirror-golden-masters.version} pin.
   */
  static final Map<String, String> CALLS =
      Map.of(
          GcProcess.PINS_MIRROR_IMAGES, PeerTarget.MAINTENANCE + " GET /maintenance/api/pins/images",
          GcProcess.MIRROR_SWEEP, PeerTarget.MIRROR + " POST /mirror/api/gc/sweep");

  /** Whether the pinned golden masters record {@code row}'s operation. */
  static boolean isRecorded(Row row) {
    return masters(row).recorded(row.interaction().state(), row.interaction().operationId());
  }

  /**
   * {@code row}'s call as {@code "<target> <METHOD> <path>"}: the recording's where there is one
   * (and then {@link #CALLS} must agree with it), {@link #CALLS}' otherwise.
   */
  static String call(Row row) {
    String written = CALLS.get(row.stepId());
    if (!isRecorded(row)) {
      if (written == null) {
        throw new IllegalStateException(
            row.stepId() + ": " + pact(row.target()).needs(row.interaction())
                + ", and GcContract.CALLS names no call for it");
      }
      return written;
    }
    Operation op = recorded(row);
    String made = row.target() + " " + op.method() + " " + op.examplePath();
    if (written != null && !written.equals(made)) {
      throw new IllegalStateException(
          row.stepId() + ": GcContract.CALLS says '" + written + "', the recording '" + made + "'");
    }
    return made;
  }

  /**
   * The client-credentials mint {@code PeerTokens} makes through quarkus-oidc-client's {@code
   * qits} client before a peer call: Basic client auth and {@code
   * grant_type=client_credentials&audience=qits-platform}. Not a gc step, so not in {@link #ROWS};
   * {@code IdpTokenMintPactTest} runs it.
   *
   * <p><b>The Basic pair is the state's caller.</b> qits-idp records the mint with the {@code
   * Authorization} its state names as {@code {authorization}}; the row sends that header as a
   * provider-state generator, and the test configures the oidc client with the pair the header
   * encodes, so what quarkus-oidc-client puts on the wire is exactly the credential the provider's
   * state honours. Without it the idp's honest answer is 401.
   */
  static final String A_PEER_CALLER = "a service client calling its peers";

  static final GoldenInteraction TOKEN_MINT =
      GoldenInteraction.of(Trigger.operation("PeerTokens.token"), A_PEER_CALLER, "issueToken")
          .header("Authorization", "{authorization}")
          .consumes("access_token");

  // --- the quarkus-oidc tenant's two startup reads (qits-708) -------------------------------------

  /**
   * The qits-idp state that records the discovery document and the JWKS. The rows below are not gc
   * steps and no class of this source tree makes their calls: the quarkus-oidc TENANT in {@code
   * service/} makes them at startup once the machine gate turns it on — first the discovery document
   * read from {@code quarkus.oidc.auth-server-url}, then the JWKS at the {@code jwks_uri} it names.
   * They belong in this service's one qits-idp pact all the same, and {@code GcConsumerPactTest}
   * reads each answer as quarkus-oidc reads it; {@code GcCallCoverageTest} holds them to the shipped
   * tenant configuration in {@code service/src/main/resources/application.properties}.
   */
  static final String IDP_SIGNING_KEY_STATE = "a published signing key";

  /** The tenant's startup reads, as qits-idp's other consumers trigger them. */
  static final Trigger STARTUP = Trigger.event("StartupEvent");

  /**
   * The discovery document: the issuer the tenant checks every bearer's {@code iss} against, and
   * where the keys are. The issuer is bound BY VALUE ({@code exact}): an idp answering another
   * issuer refuses every token this service accepts, so its type alone is not the contract.
   */
  static final GoldenInteraction IDP_DISCOVERY =
      GoldenInteraction.of(STARTUP, IDP_SIGNING_KEY_STATE, "getOpenIdConfiguration")
          .consumes("issuer", "jwks_uri", "token_endpoint")
          .exact("issuer");

  /** The JWKS: each key with what quarkus-oidc needs to build it and to pick it by {@code kid}. */
  static final GoldenInteraction IDP_JWKS =
      GoldenInteraction.of(STARTUP, IDP_SIGNING_KEY_STATE, "getJwks")
          .consumes("keys[].kid", "keys[].kty", "keys[].n", "keys[].e", "keys[].alg", "keys[].use");

  /** Both tenant reads, in the order the tenant makes them. */
  static final List<GoldenInteraction> TENANT_READS = List.of(IDP_DISCOVERY, IDP_JWKS);

  // --- qits-ingress-core's gate (qits-3260), made only with tls: wildcard -------------------------
  // Not gc steps: the gate in service/ makes them on a request that carries the credential.
  // IngressIdpPactTest makes them with the library's own IdpCalls.

  /** A caller's Basic client id and secret, relayed verbatim to {@code POST /idp/token}. */
  static final GoldenInteraction GATE_GRANT =
      GoldenInteraction.of(
              Trigger.of("call", "call", "qits-ingress-core's gate (a Basic client id and secret)"),
              "a service client with the system role",
              "issueToken")
          .header("Authorization", "{authorization}")
          .consumes("access_token");

  /** A {@code qits_tok_} value, asked about with this service's own client. */
  static final GoldenInteraction GATE_INTROSPECT =
      GoldenInteraction.of(
              Trigger.of("call", "call", "qits-ingress-core's gate (a qits_tok_ value)"),
              "a commissioned token",
              "introspectToken")
          .header("Authorization", "{authorization}")
          .consumes("accessToken", "expiresIn");

  /** idp's refusal of a deleted token: only the status is read. */
  static final GoldenInteraction GATE_INTROSPECT_REFUSED =
      GoldenInteraction.of(
              Trigger.of("call", "call", "qits-ingress-core's gate (a deleted qits_tok_ value)"),
              "a commissioned token that was deleted",
              "introspectToken")
          .header("Authorization", "{authorization}");

  /** A browser's {@code qits-session} cookie on a session path (swagger-ui, the API document). */
  static final GoldenInteraction GATE_SESSION =
      GoldenInteraction.of(
              Trigger.of("call", "call", "qits-ingress-core's session gate (a session cookie)"),
              "a signed-in person",
              "introspectSession")
          .header("Authorization", "{authorization}")
          .consumes("userId", "expiresAt");

  /** idp's answer for a session it does not know: only the status is read. */
  static final GoldenInteraction GATE_SESSION_REFUSED =
      GoldenInteraction.of(
              Trigger.of("call", "call", "qits-ingress-core's session gate (an unknown cookie)"),
              "no session with the given token",
              "introspectSession")
          .header("Authorization", "{authorization}");

  /** The gate's calls, in the qits-idp pact beside the tenant's reads. */
  static final List<GoldenInteraction> GATE =
      List.of(
          GATE_GRANT, GATE_INTROSPECT, GATE_INTROSPECT_REFUSED, GATE_SESSION, GATE_SESSION_REFUSED);

  // --- the artifacts cleanup doors (qits-2138) ---------------------------------------------------

  /**
   * The qits-artifacts state the supplied-pins cleanup listing is recorded in (the plan and the
   * sweep went with their doors, qits-2477).
   */
  static final String CLEANUP_STATE = "a repository with unpinned identities";

  /**
   * One call an artifacts cleanup door makes ({@link ArtifactsCleanup}): the door's own operation as
   * the trigger, qits-artifacts' supplied-pins operation as the row, and how the door is driven —
   * with the state's params, for the {@code {repository}} the path names.
   *
   * <p><b>Not a gc step, so not in {@link #ROWS}</b>, and {@code GcCallCoverageTest}'s gc pass knows
   * nothing of it; {@link #pact} adds these rows to the qits-artifacts pact beside the gc rows.
   *
   * <p><b>What a door reads is almost nothing</b>, and {@code consumes} says exactly that. The
   * listing's answer goes back to the caller as the text qits-artifacts sent — that
   * shape is qits-artifacts' contract with its own UI, the same reasoning that leaves a forwarded pin
   * answer unbound — so the row binds the request and the status alone.
   *
   * <p><b>Pending while the state is not in the pinned golden masters.</b> qits-artifacts recorded
   * this operation after the version {@code qits.artifacts-goservice-golden-masters.version} pins, so
   * {@link ConsumerPact#recorded()} leaves them out of the pact file and {@code GcConsumerPactTest}
   * reports each one skipped with what it needs. The pin bump that brings them in is what turns them
   * on: from then the committed pact file fails its comparison until it is rewritten with {@code
   * -Dgolden.update=true}.
   */
  record CleanupRow(
      String door,
      GoldenInteraction interaction,
      java.util.function.BiFunction<ArtifactsCleanup, Map<String, String>, PeerExchange> call) {}

  static final List<CleanupRow> CLEANUP =
      List.of(
          new CleanupRow(
              "listArtifactsCleanupRepositories",
              GoldenInteraction.of(
                  Trigger.operation("listArtifactsCleanupRepositories"),
                  CLEANUP_STATE,
                  "planGcRepositoriesWithSuppliedPins"),
              (cleanup, params) -> cleanup.repositories()));

  /** Whether the pinned qits-artifacts golden masters record {@code row}'s operation. */
  static boolean recorded(CleanupRow row) {
    return ARTIFACTS.recorded(row.interaction().state(), row.interaction().operationId());
  }

  /**
   * {@code row}'s door, outside CDI and as shipped, with the four pins answering the members of the
   * recorded request body and {@code artifacts} answering the call: the pins it reads are exactly
   * the ones the provider recorded the request with, so the request it sends is the recorded one.
   */
  static PeerExchange runCleanup(CleanupRow row, PeerClient artifacts) {
    Operation op = ARTIFACTS.operation(row.interaction().state(), row.interaction().operationId());
    FakePeers peers = ContractPeers.fakeExcept(PeerTarget.ARTIFACTS, artifacts);
    JsonNode pins = op.body().path("pins");
    for (GcPins.Source source : GcPins.Source.values()) {
      JsonNode member = pins.get(source.member());
      if (member != null) {
        peers.answer(source.path(), FakePeers.Scripted.ok(member.toString()));
      }
    }
    ArtifactsCleanup cleanup = new ArtifactsCleanup();
    cleanup.config = shippedConfig();
    cleanup.peers = peers;
    cleanup.sleeper = duration -> {};
    PeerExchange exchange = row.call().apply(cleanup, op.params());
    for (GcPins.Source source : GcPins.Source.values()) {
      if (peers.callsTo(source.path()) != 1) {
        throw new AssertionError(row.door() + " read " + source.path() + " "
            + peers.callsTo(source.path()) + " times");
      }
    }
    return exchange;
  }

  // --- the pending rows ----------------------------------------------------------------------------

  /**
   * A row waiting on a provider state that is not on the classpath yet — the same reason {@link
   * GoldenMasters#operation} would throw {@link ProviderStateMissing}, raised here instead of from
   * inside a running pact so the row can be reported as skipped rather than erroring the whole
   * suite. Not in {@link #ROWS}: {@link #pact} never embeds it, and {@code GcCallCoverageTest}'s
   * guard cannot resolve its request from a recording, so a pending row names its call itself
   * ({@code method} and {@code path}, as the step sends it) and the guard counts that instead. Once
   * the provider publishes the state, move the row into {@link #ROWS} with a real {@code consumes}
   * list built the same way every live row's is.
   *
   * @param needs what the provider's state must carry, beyond the state existing
   */
  record Pending(
      String target, String stepId, String state, String operationId, String method, String path,
      List<String> consumes, String needs) {
    String reason() {
      return ProviderStateMissing.message(PEERS.get(target).repository(), state, operationId)
          + " — needs: " + needs;
    }
  }

  /**
   * None: every call the gc process makes binds a recorded state. The mechanism stays for the next
   * row a provider has not recorded yet.
   */
  static final List<Pending> PENDING = List.of();

  private static Row row(
      String target, String stepId, String state, String operationId, Arrange arrange,
      String... consumes) {
    return new Row(
        target,
        stepId,
        GoldenInteraction.of(NIGHTLY, state, operationId).consumes(consumes),
        arrange);
  }

  /**
   * What {@code interaction}'s recording needs before it is the request this service sends, when it
   * is not (qits-3874); empty otherwise.
   *
   * <p>qits-ci is retired (qits-3382) and the {@code pins.ci} read went with it, so every {@code
   * pins} body carries {@code "ciDaemon": {}} ({@link GcPins#RETIRED_CI_DAEMON}). A provider that
   * recorded its request with qits-ci's daemon ladder in that member recorded a request no step and
   * no door makes any more: the pact mock would refuse the real one. Such a row stays out of the
   * pact file and its test reports this sentence, the same treatment as an operation the pinned
   * golden masters do not record — and the pin bump that brings in a recording with {@code
   * "ciDaemon": {}} (or none) switches it back on.
   */
  static Optional<String> retiredCiDaemon(GoldenMasters masters, GoldenInteraction interaction) {
    if (!masters.recorded(interaction.state(), interaction.operationId())) {
      return Optional.empty();
    }
    JsonNode body = masters.operation(interaction.state(), interaction.operationId()).body();
    JsonNode daemon = body == null ? null : body.path("pins").get(GcPins.RETIRED_CI_DAEMON);
    if (daemon == null || (daemon.isObject() && daemon.isEmpty())) {
      return Optional.empty();
    }
    return Optional.of(
        masters.repository() + " recorded '" + interaction.operationId() + "' ["
            + interaction.state() + "] with qits-ci's daemon pin in pins."
            + GcPins.RETIRED_CI_DAEMON + "; qits-ci is retired (qits-3382) and this service sends {}"
            + " there (qits-3874) — needs: a recording whose pins." + GcPins.RETIRED_CI_DAEMON
            + " is {} or absent");
  }

  /** {@link #retiredCiDaemon} for a gc row. */
  static Optional<String> retiredCiDaemon(Row row) {
    return retiredCiDaemon(masters(row), row.interaction());
  }

  /** The pact against each peer, its rows in table order (the pact file sorts). */
  static ConsumerPact pact(String target) {
    List<GoldenInteraction> rows = new ArrayList<>();
    for (Row row : ROWS) {
      if (row.target().equals(target) && retiredCiDaemon(row).isEmpty()) {
        rows.add(row.interaction());
      }
    }
    if (target.equals(PeerTarget.ARTIFACTS)) {
      // Left out of the file while the pinned golden masters do not record them (ConsumerPact).
      CLEANUP.stream()
          .filter(row -> retiredCiDaemon(ARTIFACTS, row.interaction()).isEmpty())
          .forEach(row -> rows.add(row.interaction()));
    }
    if (target.equals(PeerTarget.IDP)) {
      rows.add(TOKEN_MINT);
      rows.addAll(TENANT_READS);
      rows.addAll(GATE);
    }
    if (target.equals(PeerTarget.MAINTENANCE)) {
      // The scan and SBOM check processes' calls (qits-2490): one pact per peer, whoever calls.
      MaintenanceProcessesContract.ROWS.stream()
          .filter(MaintenanceProcessesContract::live)
          .forEach(row -> rows.add(row.interaction()));
    }
    return ConsumerPact.of(CONSUMER, PEERS.get(target), rows);
  }

  static GoldenMasters masters(Row row) {
    return PEERS.get(row.target());
  }

  static Operation recorded(Row row) {
    return masters(row).operation(row.interaction().state(), row.interaction().operationId());
  }

  /**
   * A stand-in for a row whose recorded interaction pins no {@code Authorization} value: {@code
   * PeerClient} now refuses to send any call with no bearer at all (qits-543), but the pact mock
   * server never asserted this header's value for those rows, so any non-blank bearer satisfies it.
   */
  private static final String DEFAULT_BEARER = "a-contract-test-bearer";

  /**
   * The token {@code PeerTokens} must hand {@code PeerClient} for {@code row}: the {@code Bearer}
   * the state's {@code authorization} param carries, where the row pins that header;
   * {@link #DEFAULT_BEARER} otherwise — a bearer is mandatory on every call now, pinned or not.
   */
  static Optional<String> bearer(Row row) {
    if (!row.interaction().requestHeaders().containsKey("Authorization")) {
      return Optional.of(DEFAULT_BEARER);
    }
    String authorization =
        masters(row).params(row.interaction().state()).get("authorization");
    if (authorization == null || !authorization.startsWith("Bearer ")) {
      throw new IllegalStateException(
          row.interaction().description() + ": the state's authorization is no Bearer");
    }
    return Optional.of(authorization.substring("Bearer ".length()));
  }

  // --- what a row arranges -----------------------------------------------------------------------

  /** {@code keep: ["qits/<application>:<sha>", …]} back into the deployment pins it was built from. */
  private static void deploymentPinsFromKeep(JsonNode recorded, GcConfig config, RunContext context) {
    ObjectNode answer = JSON.createObjectNode();
    ArrayNode pins = answer.putArray("pins");
    for (JsonNode keep : recorded.path("keep")) {
      String image = keep.asText().substring("qits/".length());
      int colon = image.lastIndexOf(':');
      ObjectNode pin = pins.addObject();
      pin.put("applicationName", image.substring(0, colon));
      pin.putArray("shas").add(image.substring(colon + 1));
    }
    seed(context, GcProcess.PINS_DEPLOYMENTS, answer);
  }

  /**
   * {@code pins: {deployments, dependencies, workspaceLaunches, projectLaunches}}. {@code ciDaemon}
   * is seeded by nothing: the step sends {@code {}} there whatever was read ({@link
   * GcPins#RETIRED_CI_DAEMON}), and a recording that carries anything else is {@link
   * #retiredCiDaemon pending}.
   */
  private static void pinsFromBody(JsonNode recorded, GcConfig config, RunContext context) {
    JsonNode pins = recorded.path("pins");
    seedIfPresent(context, GcProcess.PINS_DEPLOYMENTS, pins.get("deployments"));
    seedIfPresent(context, GcProcess.PINS_DEPENDENCIES, pins.get("dependencies"));
    seedIfPresent(context, GcProcess.PINS_WORKSPACES, pins.get("workspaceLaunches"));
    seedIfPresent(context, GcProcess.PINS_PROJECTS, pins.get("projectLaunches"));
  }

  /**
   * {@code repositories} is the catalogue the step read; {@code keepPrefixes} is the recording's
   * setting, which is not the shipped one ({@code environment/,release/}).
   */
  private static void catalogueFromBody(JsonNode recorded, GcConfig config, RunContext context) {
    ObjectNode catalogue = JSON.createObjectNode();
    catalogue.set("repositories", recorded.path("repositories").deepCopy());
    seed(context, GcProcess.REPOS_CATALOGUE, catalogue);
    List<String> prefixes = new ArrayList<>();
    recorded.path("keepPrefixes").forEach(prefix -> prefixes.add(prefix.asText()));
    config.branchKeepPrefixes = prefixes;
  }

  /** {@code pins.images}: the image pin answer qits-maintenance gave, sent whole. */
  private static void mirrorPinsFromBody(JsonNode recorded, GcConfig config, RunContext context) {
    seedIfPresent(context, GcProcess.PINS_MIRROR_IMAGES, recorded.path("pins").get("images"));
  }

  /** {@code claims}: the claim set qits-deployments answered, sent whole. */
  private static void claimsFromBody(JsonNode recorded, GcConfig config, RunContext context) {
    ObjectNode answer = JSON.createObjectNode();
    answer.set("claims", recorded.path("claims").deepCopy());
    seed(context, GcProcess.CLAIMS_IDP_CLIENTS, answer);
  }

  private static void seedIfPresent(RunContext context, String stepId, JsonNode answer) {
    if (answer != null) {
      seed(context, stepId, answer);
    }
  }

  private static void seed(RunContext context, String stepId, JsonNode answer) {
    context.record(stepId, answer, answer.toString());
  }

  // --- running a row -----------------------------------------------------------------------------

  /**
   * The gc process as shipped: {@code META-INF/microprofile-config.properties}, outside CDI. The
   * one thing not as shipped is the wait between two asks of a 503 pin read (qits-1733): it is a
   * no-op, so a row that answers 503 never holds the suite for the shipped thirty seconds.
   */
  static GcProcess process(GcConfig config) {
    GcProcess process = new GcProcess();
    process.config = config;
    process.sleeper = duration -> {};
    return process;
  }

  /** The shipped gc settings, read from the file the jar ships them in. */
  static GcConfig shippedConfig() {
    Properties shipped = new Properties();
    try (InputStream in =
        GcContract.class.getResourceAsStream("/META-INF/microprofile-config.properties")) {
      shipped.load(in);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    String prefix = "qits.orchestrator.gc.";
    GcConfig config = new GcConfig();
    config.imageKeepPrefixes = list(shipped.getProperty(prefix + "image-keep-prefixes"));
    config.branchKeepPrefixes = list(shipped.getProperty(prefix + "branch-keep-prefixes"));
    config.imageMinAge = Duration.parse(shipped.getProperty(prefix + "image-min-age"));
    config.volumeMinAge = Duration.parse(shipped.getProperty(prefix + "volume-min-age"));
    config.buildCacheKeepBytes =
        Long.parseLong(shipped.getProperty(prefix + "build-cache-keep-bytes"));
    config.builderCacheKeepBytes =
        Long.parseLong(shipped.getProperty(prefix + "builder-cache-keep-bytes"));
    config.tagsSweepCallTimeout =
        Duration.parse(shipped.getProperty(prefix + "tags-sweep-call-timeout"));
    config.pinsRetryAttempts =
        Integer.parseInt(shipped.getProperty(prefix + "pins.retry.attempts"));
    config.pinsRetryDelay = Duration.parse(shipped.getProperty(prefix + "pins.retry.delay"));
    config.mirrorSweepCallTimeout =
        Duration.parse(shipped.getProperty(prefix + "mirror-sweep-call-timeout"));
    return config;
  }

  private static List<String> list(String value) {
    return Arrays.stream(value.split(",")).map(String::trim).filter(s -> !s.isEmpty()).toList();
  }

  static StepDefinition step(GcProcess process, String stepId) {
    return process.steps().stream()
        .filter(s -> s.id().equals(stepId))
        .findFirst()
        .orElseThrow(() -> new IllegalArgumentException("no gc step " + stepId));
  }

  /**
   * {@code row}'s step, arranged to send the recorded request, calling {@code peers} — on a dry run
   * when the recorded request says {@code "dryRun": true} (qits-mirror's {@code sweepGc} is recorded
   * so), a live one otherwise.
   */
  static StepResult run(Row row, PeerClient peers) {
    Operation op = recorded(row);
    GcConfig config = shippedConfig();
    boolean dryRun = op.body() != null && op.body().path("dryRun").asBoolean(false);
    RunContext context = new RunContext(UUID.randomUUID(), dryRun, peers);
    row.arrange().apply(op.body() == null ? null : examples(op.body(), op), config, context);
    return step(process(config), row.stepId()).body().run(context);
  }

  /** The step run against the provider's WHOLE recorded answer, through a fake. */
  static StepResult againstRecording(Row row) {
    FakePeers fake = ContractPeers.fake();
    fake.answer(
        recorded(row).examplePath(),
        FakePeers.Scripted.ok(
            masters(row).body(row.interaction().state(), row.interaction().operationId())));
    return run(row, fake);
  }

  /**
   * The step run against the provider's recorded answer cut to what the row {@code consumes}: the
   * same line as {@link #againstRecording}, or {@code consumes} misses a field the step reads.
   */
  static StepResult againstConsumed(Row row) {
    JsonNode whole =
        masters(row).json(row.interaction().state(), row.interaction().operationId());
    List<List<String>> paths = new ArrayList<>();
    for (String path : row.interaction().consumes()) {
      List<String> steps = new ArrayList<>();
      for (String key : path.split("\\.")) {
        if (key.equals("[]")) {
          // A top-level array ("[]", "[].name"): no key before the elements.
          steps.add("[]");
        } else if (key.endsWith("[]")) {
          steps.add(key.substring(0, key.length() - 2));
          steps.add("[]");
        } else {
          steps.add(key);
        }
      }
      paths.add(steps);
    }
    FakePeers fake = ContractPeers.fake();
    fake.answer(
        recorded(row).examplePath(), FakePeers.Scripted.ok(consumed(whole, paths).toString()));
    return run(row, fake);
  }

  /**
   * {@code whole} cut to the {@code consumes} paths of a row ({@code "a.b"}, {@code "a[]"}, {@code
   * "[].x"}): what a row's step must read the same line from as from the whole answer.
   */
  static JsonNode cutTo(JsonNode whole, List<String> consumes) {
    List<List<String>> paths = new ArrayList<>();
    for (String path : consumes) {
      List<String> steps = new ArrayList<>();
      for (String key : path.split("\\.")) {
        if (key.equals("[]")) {
          steps.add("[]");
        } else if (key.endsWith("[]")) {
          steps.add(key.substring(0, key.length() - 2));
          steps.add("[]");
        } else {
          steps.add(key);
        }
      }
      paths.add(steps);
    }
    return consumed(whole, paths);
  }

  /** {@code node} holding only {@code paths}; an array read without fields keeps empty elements. */
  private static JsonNode consumed(JsonNode node, List<List<String>> paths) {
    if (paths.stream().anyMatch(List::isEmpty)) {
      return node;
    }
    if (node.isArray()) {
      List<List<String>> rest = new ArrayList<>();
      for (List<String> path : paths) {
        if (path.getFirst().equals("[]")) {
          rest.add(path.subList(1, path.size()));
        }
      }
      ArrayNode out = JSON.createArrayNode();
      for (JsonNode element : node) {
        boolean bare = rest.stream().allMatch(List::isEmpty);
        out.add(bare && element.isContainerNode() ? JSON.createObjectNode() : consumed(element, rest));
      }
      return out;
    }
    ObjectNode out = JSON.createObjectNode();
    node.properties()
        .forEach(
            field -> {
              List<List<String>> rest = new ArrayList<>();
              for (List<String> path : paths) {
                if (path.getFirst().equals(field.getKey())) {
                  rest.add(path.subList(1, path.size()));
                }
              }
              if (!rest.isEmpty()) {
                out.set(field.getKey(), consumed(field.getValue(), rest));
              }
            });
    return out;
  }

  /** {@code value} with every {@code "{param}"} string replaced by the state's example. */
  private static JsonNode examples(JsonNode value, Operation op) {
    if (value.isTextual()) {
      return TextNode.valueOf(op.example(value.asText()));
    }
    if (value.isArray()) {
      ArrayNode out = JSON.createArrayNode();
      value.forEach(element -> out.add(examples(element, op)));
      return out;
    }
    if (value.isObject()) {
      ObjectNode out = JSON.createObjectNode();
      value.properties().forEach(field -> out.set(op.example(field.getKey()), examples(field.getValue(), op)));
      return out;
    }
    return value;
  }

  private GcContract() {}
}
