package eu.wohlben.qits.orchestrator.process.gc;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import eu.wohlben.qits.orchestrator.peer.PeerTarget;
import eu.wohlben.qits.orchestrator.process.RunContext;
import eu.wohlben.qits.orchestrator.process.StepDefinition;
import eu.wohlben.qits.orchestrator.process.StepResult;
import eu.wohlben.qits.orchestrator.process.TechnicalProcess;
import eu.wohlben.qits.orchestrator.run.RunStatus;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.util.List;
import java.util.Optional;

/**
 * The gc process: the platform's one deletion run, across every store that grows.
 *
 * <h2>Who deletes what</h2>
 *
 * Nothing here. Registry blobs, tags and manifests are qits-artifacts' own GC engine; host images,
 * orphan volumes and buildkit cache are qits-containers', which is the component that holds the
 * platform's docker socket. This process reads the pin set, hands it to the deleters and records
 * what each one said.
 *
 * <h2>The pins, and why they are read here</h2>
 *
 * <p>A pin is something that must survive a collection: an image sha a restart or a rollback would
 * pull ({@code pins.deployments}), a
 * version a repository's main still references in a manifest ({@code pins.dependencies}) and the
 * image a launch would pull TODAY ({@code pins.workspaces}, {@code pins.projects}). They are read ONCE per run and
 * handed to every deleter, so every deleter judges against one answer taken at one moment.
 *
 * <p><b>The last three are CONSUMPTION rather than deployment</b>, which is why the first could not
 * stand in for them: nothing deploys a library a pom pins, and nothing deploys the
 * workspace image a person's next click pulls. A release-age rule cannot see either, so before
 * these steps existed the only thing keeping them alive was how recently somebody happened to ask
 * for them.
 *
 * <p><b>Four sources, and no two of them are the same claim.</b> {@code pins.deployments} is what
 * serves right now; {@code pins.dependencies} is what source
 * still references; {@code pins.workspaces} and {@code pins.projects} are what a launch pulls TODAY,
 * read by the service that would do the pulling, out of the config it is actually running with.
 * Image versions come from each service's own config, built from its pom, so each launching service
 * answers for itself. (A sixth source, {@code pins.images} from qits-configuration, was removed in
 * qits-1176: that service no longer holds image names.)
 *
 * <p><b>{@code pins.ci} is gone too</b> (qits-3874). It read qits-ci's daemon ladder ({@code GET
 * /ci/api/daemon}), the {@code qits-ci-daemon} versions qits-ci was rolling out; qits-3382 retired
 * qits-ci and that daemon, so the read failed on every run and, through the edges below, skipped
 * every deleter. What it pinned is needed by nothing now, and what is still needed was never its to
 * pin: a daemon any manifest still carries is {@code pins.dependencies}' (its {@code daemon}
 * ecosystem), and a running service's image is a deployment's. Its {@code ciDaemon} member still travels in the {@code pins} body as {@code {}},
 * because the receivers still require it ({@link GcPins#RETIRED_CI_DAEMON}). Runs recorded before
 * the removal still carry a {@code pins.ci} row, and read back like any other.
 *
 * <p><b>They are read here because this is the one component that holds an idp client for every
 * peer.</b> qits-artifacts' own HTTP pin readers stay as its no-body fallback, and they are exactly
 * what was 401-ing: a credential-less reader of a guarded peer. A supplied pin set moves that read
 * to the caller that can authenticate.
 *
 * <p><b>Fail-closed, and the edges are what makes it so.</b> Every step that deletes depends on all
 * FOUR pin reads ({@link #PIN_SOURCES}), so one failed pin read skips every deleter in every store —
 * the registry, host images, volumes, build cache, branches, tags and service clients alike. The
 * one exception is {@code mirror.sweep}, whose fail-safe is qits-mirror's own (below).
 * Only the reads and the opening measurements still run. A pin read FAILS
 * not only when its peer cannot be reached or refuses, but also when its answer cannot be read
 * whole — cut off, or not JSON ({@link StepResult#ofKeepSet}). Before ticket qits-1175 a cut-off
 * answer SUCCEEDED as an empty pin set, and only qits-artifacts' own empty-source guard stopped a
 * plan that condemned everything maintenance pins.
 *
 * <p><b>A 503 is asked again before it counts</b> (ticket qits-1733, {@link GcPins#read}). Each pin
 * read is one GET, and a peer that answers 503 is asked again, up to {@code
 * qits.orchestrator.gc.pins.retry.attempts} reads in all, {@code ...pins.retry.delay} apart.
 * qits-maintenance answers 503 for the seconds its pin set is incomplete and heals it in the
 * background; read once, that window was a FAILED run that deleted nothing, twelve times in one
 * week. Only the 503 is re-asked: another status, an unreachable peer and an unreadable 2xx fail at
 * once, and the last 503 fails the step — so fail-closed is exactly what it was, only later.
 *
 * <h2>The steps</h2>
 *
 * <pre>
 * usage.before           containers     GET  /containers/api/gc/usage
 * artifacts.usage.before artifacts      GET  /artifacts/api/store/summary
 * pins.deployments       deployments    GET  /deployments/api/pins
 * pins.dependencies      maintenance    GET  /maintenance/api/pins
 * pins.workspaces        workspaces     GET  /workspaces/api/pins
 * pins.projects          projects       GET  /projects/api/pins
 * pins.mirror-images     maintenance    GET  /maintenance/api/pins/images   (no edge; gates nothing)
 * artifacts.plan         artifacts      POST /artifacts/api/gc/plan {pins}   ← pins.*
 * artifacts.sweep        artifacts      POST /artifacts/api/gc/sweep {pins}  ← artifacts.plan, pins.*
 * containers.images      containers     POST /containers/api/gc/images       ← pins.*
 * containers.volumes     containers     POST /containers/api/gc/volumes      ← usage.before, pins.*
 * containers.build-cache containers     POST /containers/api/gc/build-cache  ← usage.before, pins.*
 * repos.catalogue        githost        GET  /githost/api/repository-records
 * branches.sweep         workspaces     POST /workspaces/api/gc/branches     ← repos.catalogue, pins.*
 * tags.sweep             githost        POST /githost/api/gc/tags {pins}     ← pins.*, repos.catalogue
 * claims.idp-clients     deployments    GET  /deployments/api/claims/idp-clients
 * idp.service-clients    idp            POST /idp/api/gc/service-clients     ← claims.idp-clients, pins.*
 * mirror.sweep           mirror         POST /mirror/api/gc/sweep {pins:{images}}  (no edge)
 * artifacts.usage.after  artifacts      GET  /artifacts/api/store/summary    ← artifacts.sweep
 * usage.after            containers     GET  /containers/api/gc/usage        ← everything that frees disk
 * </pre>
 *
 * <p>{@code pins.*} in the table is the four {@link #PIN_SOURCES}; {@code pins.mirror-images} is
 * not one of them (below).
 *
 * <p><b>{@code artifacts.sweep} is FAILED on a 200 that reports a problem</b> (ticket qits-3560):
 * {@code aborted} set, a type's {@code error} set, or any {@code warnings} — a broken item that
 * qits-artifacts repaired instead of refusing. The run is then FAILED and the executor's WARN names
 * it, so a collector that refuses or repairs every night is never a green run. A dry rehearsal
 * fails {@code artifacts.plan} on the plan's {@code warnings} the same way; a real run does not,
 * because a FAILED plan would skip the sweep that does the repair.
 *
 * <p><b>{@code pins.workspaces} and {@code pins.projects} ride peers this process already drives.</b>
 * qits-workspaces is the branch sweep's peer and qits-projects was the tag sweep's when the pin read
 * was added (the sweep is the githost's since qits-3841), so the two effective pin reads cost no
 * target url, no oidc client and no new configuration — only a second path on a socket that was
 * already open. That is the whole reason the pattern scales: the service that would
 * do the pulling is, on this platform, usually a service the orchestrator can already authenticate
 * to.
 *
 * <p><b>The branch sweep is the same pin pattern, one store further out.</b> The repository
 * catalogue is its keep-set's complement — the iteration set — read here for the same reason the
 * pins are, and handed to qits-workspaces, which owns branch semantics: what a branch's parent is,
 * whether a workspace stands on it, and the single cleanup criterion every UI click already goes
 * through. The catalogue is the githost's repository rows ({@code GET
 * /githost/api/repository-records}), since the githost owns them (qits-3387); it was qits-projects'
 * {@code GET /projects/api/repositories} before. A failed catalogue read skips the sweep (nothing deletes over a list it could not
 * read); {@code usage.after} does not wait for it, because deleted refs free no docker disk.
 *
 * <p>{@code usage.before} and {@code usage.after} are the same call twice, and the pair is the
 * point: the run's own measurement of what it achieved, taken by the component that owns the store
 * rather than added up from what each step claimed.
 *
 * <p><b>{@code artifacts.usage.*} is the second plane of the same measurement, and it exists
 * because the first one cannot see it.</b> The registry's bytes are rows in qits-artifacts' postgres
 * and files behind them — invisible to the docker read, which knows only the host's images,
 * containers, volumes and cache. A run whose whole receipt was {@code docker system df} therefore
 * reported a platform that was not growing while the registry did: the 2026-09-04 storage incident
 * was 50 GB nobody's receipt showed. Its after-step hangs off the registry sweep alone rather than
 * off everything that frees disk, so a broken container prune still leaves the registry's own
 * before-and-after in the run.
 *
 * <p><b>There is no {@code configuration.entries} step any more</b> (epic qits-765). It asked
 * qits-configuration to delete entries of retired keys; that service is retired and nothing reads
 * its store, so the step went with it. Runs recorded before the removal still carry a
 * {@code configuration.entries} row, and they read back like any other: a stored step row is
 * free text against the definition, never looked up in it.
 *
 * <p><b>{@code tags.sweep} decommissions git tags, on the platform's git host and on its backup
 * twin alike.</b> The githost owns both addresses, so it is the one asked ({@code POST
 * /githost/api/gc/tags}, qits-3841); it was qits-projects' {@code POST /projects/api/gc/tags}
 * until qits-projects-goservice stopped serving that route. It carries every pin this run read — all FOUR, the
 * same {@code pins} object {@link #pinsBody} sends — because a tag can be the thing any one of them
 * protects: a sha a deployment still serves, a version a dependency manifest references, or an
 * image a launch would pull. {@code repos.catalogue} is the iteration set, the same role it plays
 * for the branch sweep. Fail-closed applies to all six edges alike: an unread pin, or an unread
 * catalogue, skips the sweep before its body runs. It is not a {@code usage.after} dependency either
 * — a decommissioned tag frees no docker disk — and it runs on a dry run too, the same reasoning as
 * {@code branches.sweep}.
 *
 * <p><b>{@code idp.service-clients} deletes service clients, and its keep-set is a CLAIM rather
 * than a pin</b> (ticket qits-878). Every application that declares an {@code idp:client} resource
 * has qits-deployments provision a client for it; when the application goes away, the client stays
 * in qits-idp with nothing to say it is dead. qits-deployments is the one service that knows which
 * client ids are still claimed, so {@code claims.idp-clients} reads them and the sweep hands its
 * {@code claims} array to qits-idp VERBATIM — the owner of the store judges what is unclaimed,
 * what is still in its grace window and which client is the caller itself. Fail-closed is the same
 * edge as everywhere else: a failed claims read, or any failed pin read, skips the sweep before its
 * body runs. And it is
 * stricter than an edge on one point: a read that SUCCEEDED with zero claims is refused in the body
 * rather than sent, because an empty claim set would condemn every service client on the platform —
 * this orchestrator's own included — and a live platform always has at least that one claim. It
 * runs on a dry run too; qits-idp honours the flag itself. It frees no disk, so it hangs off
 * neither {@code usage.after} plane.
 *
 * <p><b>{@code mirror.sweep} is qits-mirror's eviction, and this run is its only clock</b> (ticket
 * qits-2253). The mirror's pull-through caches used to evict on a cron of their own, by an access
 * window; its mirrored image TAGS are now evicted by pins instead — the image versions every
 * repository's manifests still name, which qits-maintenance answers at {@code GET
 * /maintenance/api/pins/images} and {@code pins.mirror-images} reads, with the same 503 retry as
 * every pin read ({@link GcPins#read}). The answer is handed to qits-mirror VERBATIM as {@code
 * {"pins":{"images":<answer>},"dryRun":…}}; qits-mirror judges the tags, and its own rules decide
 * everything else it caches.
 *
 * <p><b>That pin read is deliberately NOT one of the {@link #PIN_SOURCES}, and nothing hangs off
 * it.</b> It protects the mirror's tags and nothing else, so it gates no other deleter, it is in no
 * {@code pins} body qits-artifacts or qits-projects reads ({@link GcPins#pinsObject} iterates
 * {@link GcPins.Source} alone), and {@code mirror.sweep} carries no edge on it either. The mirror
 * owns the fail-safe instead: a sweep sent WITHOUT {@code pins.images} keeps its old window rule for
 * tags, so when the read fails the sweep still runs, without {@code pins}, and its row says the pins
 * were absent and why ({@link RunContext#failure}). Failing closed here would leave the mirror with
 * no eviction at all on any night maintenance cannot answer, which is the outcome the window rule
 * exists to prevent. An image pin set that answered EMPTY is a failed read rather than a pin set:
 * qits-mirror refuses one with 400, because it would read as "nothing is pinned".
 *
 * <p>It runs on a dry run too, with {@code dryRun} in the body — qits-mirror honours the flag
 * itself, the {@code branches.sweep} reasoning — and no step depends on it: a mirror that fails or
 * times out ({@link GcConfig#mirrorSweepCallTimeout}, the sweep is synchronous and can take
 * minutes) is a FAILED row and a FAILED run, and every other store's step still runs. It frees no
 * docker disk this run measures, so it hangs off neither {@code usage.after} plane, and it sits
 * after every other deleter so a slow mirror delays nothing else.
 *
 * <p><b>{@code toggles.retirement} is the clock of qits-toggles' retirement run</b> (epic qits-2542,
 * qits-2703): {@code POST /toggles/api/retirement/runs}, {@code ?dryRun=true} on a dry run.
 * qits-toggles reads the deployed consumers' pacts itself and files a removal ticket for every
 * toggle none of them has used for three days; this service decides nothing about it. It deletes
 * nothing, so it has no edge and nothing waits on it, and it is the LAST step: it frees no disk
 * either measurement could see, and a slow pact read behind it then delays no deleter.
 */
@ApplicationScoped
public class GcProcess implements TechnicalProcess {

  /** The kind, in every url and in every stored row. */
  public static final String KIND = "gc";

  static final String USAGE_BEFORE = "usage.before";
  static final String ARTIFACTS_USAGE_BEFORE = "artifacts.usage.before";
  static final String PINS_DEPLOYMENTS = "pins.deployments";
  static final String PINS_DEPENDENCIES = "pins.dependencies";
  static final String PINS_WORKSPACES = "pins.workspaces";
  static final String PINS_PROJECTS = "pins.projects";
  /**
   * qits-mirror's image pins (ticket qits-2253). NOT {@code pins.images}: that id was a sixth pin
   * source read from qits-configuration and retired by qits-1176, and old runs still carry rows
   * under it.
   */
  static final String PINS_MIRROR_IMAGES = "pins.mirror-images";
  static final String ARTIFACTS_PLAN = "artifacts.plan";
  static final String ARTIFACTS_SWEEP = "artifacts.sweep";
  static final String CONTAINERS_IMAGES = "containers.images";
  static final String CONTAINERS_VOLUMES = "containers.volumes";
  static final String CONTAINERS_BUILD_CACHE = "containers.build-cache";
  static final String REPOS_CATALOGUE = "repos.catalogue";
  static final String BRANCHES_SWEEP = "branches.sweep";
  static final String TAGS_SWEEP = "tags.sweep";
  static final String CLAIMS_IDP_CLIENTS = "claims.idp-clients";
  static final String IDP_SERVICE_CLIENTS = "idp.service-clients";
  static final String MIRROR_SWEEP = "mirror.sweep";
  static final String ARTIFACTS_USAGE_AFTER = "artifacts.usage.after";
  static final String USAGE_AFTER = "usage.after";
  static final String TOGGLES_RETIREMENT = "toggles.retirement";

  /**
   * The four pin reads. Every step that deletes depends on ALL of them (ticket qits-1175): a run
   * with one pin source unread deletes nothing in any store, not only in the stores that source
   * protects. A pin source added here is an edge added to every deleter at once.
   */
  static final List<String> PIN_SOURCES =
      List.of(
          PINS_DEPLOYMENTS, PINS_DEPENDENCIES, PINS_WORKSPACES, PINS_PROJECTS);

  /** A deleter's own edge first, then every pin source. */
  private static List<String> withPins(String own) {
    List<String> edges = new java.util.ArrayList<>();
    edges.add(own);
    edges.addAll(PIN_SOURCES);
    return edges;
  }

  /** Every pin source, then the deleter's own edge — the order tags.sweep has always listed. */
  private static List<String> pinsThen(String own) {
    List<String> edges = new java.util.ArrayList<>(PIN_SOURCES);
    edges.add(own);
    return edges;
  }

  private static final String USAGE_PATH = "/containers/api/gc/usage";

  private static final String STORE_PATH = "/artifacts/api/store/summary";

  static final String MIRROR_IMAGE_PINS_PATH = "/maintenance/api/pins/images";

  static final String MIRROR_SWEEP_PATH = "/mirror/api/gc/sweep";

  static final String TOGGLES_RETIREMENT_PATH = "/toggles/api/retirement/runs";

  /** The githost's repository rows, the catalogue the branch sweep runs over (qits-3387). */
  static final String REPOSITORY_RECORDS_PATH = "/githost/api/repository-records";

  /** The githost's tag collection, the tag sweep's door since qits-projects dropped its (qits-3841). */
  static final String TAGS_SWEEP_PATH = "/githost/api/gc/tags";

  private static final ObjectMapper JSON = new ObjectMapper();

  @Inject GcConfig config;

  /**
   * How a pin read waits between two asks — {@link GcPins.Sleeper}, so a suite that drives the
   * shipped thirty-second delay never actually waits it out. The real wait in production; a test
   * outside CDI swaps in its own.
   */
  GcPins.Sleeper sleeper = GcPins.Sleeper.THREAD;

  @Override
  public String kind() {
    return KIND;
  }

  @Override
  public String name() {
    return "Garbage collection";
  }

  @Override
  public String description() {
    return "Reads the platform's pin set once, then asks every store's own owner to delete what"
        + " nothing pins: registry identities and blobs (qits-artifacts), host images, orphan"
        + " volumes and buildkit cache (qits-containers), service clients nothing claims"
        + " (qits-idp), and mirrored images no manifest pins (qits-mirror). Measures host disk and"
        + " the registry store before and after, and last asks qits-toggles to ticket every"
        + " toggle no deployed pact uses any more.";
  }

  /**
   * An owner decided a commissioned agent may start a gc run, dry or real, with no more guard than
   * that — the one process {@code qits:agent} may start.
   */
  @Override
  public boolean agentStartable() {
    return true;
  }

  @Override
  public List<StepDefinition> steps() {
    return List.of(
        new StepDefinition(
            USAGE_BEFORE,
            "Disk usage before",
            PeerTarget.CONTAINERS,
            List.of(),
            context ->
                StepResult.of(
                    context.peers().get(PeerTarget.CONTAINERS, USAGE_PATH),
                    answer -> GcSummaries.usage(answer.json()))),
        new StepDefinition(
            ARTIFACTS_USAGE_BEFORE,
            "Registry store before",
            PeerTarget.ARTIFACTS,
            List.of(),
            context ->
                StepResult.of(
                    context.peers().get(PeerTarget.ARTIFACTS, STORE_PATH),
                    answer -> GcSummaries.storeUsage(answer.json()))),
        pinStep(GcPins.Source.DEPLOYMENTS),
        pinStep(GcPins.Source.DEPENDENCIES),
        pinStep(GcPins.Source.WORKSPACES),
        pinStep(GcPins.Source.PROJECTS),
        new StepDefinition(
            PINS_MIRROR_IMAGES,
            "Mirror image pins",
            PeerTarget.MAINTENANCE,
            List.of(),
            this::mirrorImagePins),
        new StepDefinition(
            ARTIFACTS_PLAN,
            "Plan the registry collection",
            PeerTarget.ARTIFACTS,
            PIN_SOURCES,
            // A dry rehearsal fails on the plan's warnings, as the sweep it stands in for would. A
            // real run does not: failing here would skip the sweep, and the sweep is what repairs.
            context ->
                StepResult.ofReport(
                    context
                        .peers()
                        .post(PeerTarget.ARTIFACTS, "/artifacts/api/gc/plan", pinsBody(context)),
                    answer -> GcSummaries.artifactsPlan(answer.json()),
                    answer ->
                        context.dryRun()
                            ? GcSummaries.artifactsPlanProblems(answer.json())
                            : null)),
        new StepDefinition(
            ARTIFACTS_SWEEP,
            "Sweep the registry",
            PeerTarget.ARTIFACTS,
            // Every pin read as well as the plan, because this is the step that DELETES and its body
            // is its own pinsBody rather than the plan's. The plan edge already carries all four
            // transitively; naming them here is the doctrine rather than the mechanism — a step that
            // deletes on the strength of a pin carries that pin's edge, so a source added to the
            // body is a source that cannot be added without this list noticing.
            withPins(ARTIFACTS_PLAN),
            context ->
                context.dryRun()
                    ? StepResult.skipped("dry run")
                    : StepResult.ofReport(
                        context
                            .peers()
                            .post(
                                PeerTarget.ARTIFACTS, "/artifacts/api/gc/sweep", pinsBody(context)),
                        answer -> GcSummaries.artifactsSweep(answer.json()),
                        answer -> GcSummaries.artifactsSweepProblems(answer.json()))),
        new StepDefinition(
            CONTAINERS_IMAGES,
            "Collect host images",
            PeerTarget.CONTAINERS,
            PIN_SOURCES,
            context ->
                StepResult.of(
                    context
                        .peers()
                        .post(PeerTarget.CONTAINERS, "/containers/api/gc/images", imagesBody(context)),
                    answer -> GcSummaries.images(answer.json()))),
        new StepDefinition(
            CONTAINERS_VOLUMES,
            "Collect orphan volumes",
            PeerTarget.CONTAINERS,
            withPins(USAGE_BEFORE),
            context ->
                StepResult.of(
                    context
                        .peers()
                        .post(
                            PeerTarget.CONTAINERS,
                            "/containers/api/gc/volumes",
                            volumesBody(context)),
                    answer -> GcSummaries.volumes(answer.json()))),
        new StepDefinition(
            CONTAINERS_BUILD_CACHE,
            "Prune the build cache",
            PeerTarget.CONTAINERS,
            // usage.before and the pins, NOT containers.images. A prune needs no pin set of its own,
            // but a run with an unread pin source deletes nothing anywhere (qits-1175). Declaration
            // order still puts it after the image sweep, which is all the ordering it ever wanted.
            withPins(USAGE_BEFORE),
            context ->
                StepResult.of(
                    context
                        .peers()
                        .post(
                            PeerTarget.CONTAINERS,
                            "/containers/api/gc/build-cache",
                            buildCacheBody(context)),
                    answer -> GcSummaries.buildCache(answer.json()))),
        new StepDefinition(
            REPOS_CATALOGUE,
            "Repository catalogue",
            PeerTarget.GITHOST,
            List.of(),
            context ->
                StepResult.of(
                    context.peers().get(PeerTarget.GITHOST, REPOSITORY_RECORDS_PATH),
                    answer -> GcSummaries.repositoryCatalogue(answer.json()))),
        new StepDefinition(
            BRANCHES_SWEEP,
            "Sweep merged branches",
            PeerTarget.WORKSPACES,
            withPins(REPOS_CATALOGUE),
            context ->
                StepResult.of(
                    context
                        .peers()
                        .post(
                            PeerTarget.WORKSPACES,
                            "/workspaces/api/gc/branches",
                            branchesBody(context)),
                    answer -> GcSummaries.branchesSweep(answer.json()))),
        new StepDefinition(
            TAGS_SWEEP,
            "Decommissioned git tags",
            PeerTarget.GITHOST,
            pinsThen(REPOS_CATALOGUE),
            context ->
                StepResult.of(
                    context
                        .peers()
                        .post(
                            PeerTarget.GITHOST,
                            TAGS_SWEEP_PATH,
                            tagsSweepBody(context),
                            config.tagsSweepCallTimeout()),
                    answer -> GcSummaries.tagsSweep(answer.json()))),
        new StepDefinition(
            CLAIMS_IDP_CLIENTS,
            "Service-client claims",
            PeerTarget.DEPLOYMENTS,
            List.of(),
            context ->
                StepResult.of(
                    context
                        .peers()
                        .get(PeerTarget.DEPLOYMENTS, "/deployments/api/claims/idp-clients"),
                    answer -> GcSummaries.idpClientClaims(answer.json()))),
        new StepDefinition(
            IDP_SERVICE_CLIENTS,
            "Unclaimed service clients",
            PeerTarget.IDP,
            withPins(CLAIMS_IDP_CLIENTS),
            GcProcess::serviceClients),
        new StepDefinition(
            MIRROR_SWEEP,
            "Evict the mirror",
            PeerTarget.MIRROR,
            // NO edge, not even on pins.mirror-images: a failed image pin read still sweeps, without
            // pins, and qits-mirror falls back to its window rule for tags (qits-2253).
            List.of(),
            this::mirrorSweep),
        new StepDefinition(
            ARTIFACTS_USAGE_AFTER,
            "Registry store after",
            PeerTarget.ARTIFACTS,
            // The registry sweep alone. The docker measurement below waits on everything that frees
            // host disk; the registry's own bytes are freed by exactly one step, so a container
            // prune that failed must not cost the run the one figure that would have shown the
            // registry shrinking.
            List.of(ARTIFACTS_SWEEP),
            context ->
                StepResult.of(
                    context.peers().get(PeerTarget.ARTIFACTS, STORE_PATH),
                    answer -> GcSummaries.storeUsage(answer.json()))),
        new StepDefinition(
            USAGE_AFTER,
            "Disk usage after",
            PeerTarget.CONTAINERS,
            List.of(ARTIFACTS_SWEEP, CONTAINERS_IMAGES, CONTAINERS_VOLUMES, CONTAINERS_BUILD_CACHE),
            context ->
                StepResult.of(
                    context.peers().get(PeerTarget.CONTAINERS, USAGE_PATH),
                    answer -> GcSummaries.usage(answer.json()))),
        new StepDefinition(
            TOGGLES_RETIREMENT,
            "Retire unused toggles",
            PeerTarget.TOGGLES,
            // NO edge, and nothing depends on it: it deletes nothing (a removal ticket asks a person
            // to delete a declaration), so no pin guards it, and a qits-toggles or qits-maintenance
            // that is down must cost the night none of its reclaim.
            List.of(),
            GcProcess::togglesRetirement));
  }

  /**
   * {@code toggles.retirement} (epic qits-2542, qits-2703): qits-toggles' retirement run, which files
   * a MAINTENANCE ticket "remove toggle &lt;slug&gt;" for every declared toggle no deployed
   * consumer's pact has used for three days, comments on and drops the ticket of a toggle that is
   * used again, and reads the deployed pacts itself — the decision and the ticket are qits-toggles',
   * the owner of the toggles; this step is only its clock.
   *
   * <p><b>A dry gc run asks for a dry retirement run</b>, {@code ?dryRun=true}, and qits-toggles then
   * files, drops and records nothing and answers what it would. A real run sends the bare path, which
   * is exactly the request qits-toggles' golden master records (the door's {@code dryRun} defaults to
   * false).
   *
   * <p><b>It runs LAST, after both measurements.</b> It frees no disk, so it belongs to neither {@code
   * usage.after} plane, and a slow qits-maintenance read behind it (qits-toggles reads every deployed
   * consumer's pact) then delays no deleter and no measurement. A failure is a FAILED row and a FAILED
   * run, like any step's; every deleter has already run by then, and would run anyway, since nothing
   * depends on it. A 502 is qits-toggles failing closed: its pact read failed and it filed nothing.
   */
  static StepResult togglesRetirement(RunContext context) {
    String path = TOGGLES_RETIREMENT_PATH + (context.dryRun() ? "?dryRun=true" : "");
    return StepResult.of(
        context.peers().post(PeerTarget.TOGGLES, path, null),
        answer -> GcSummaries.togglesRetirement(answer.json()));
  }

  /**
   * One {@code pins.*} step: the source's read as {@link GcPins#read} makes it — judged by {@link
   * StepResult#ofKeepSet} and asked again while the peer answers 503 (ticket qits-1733), up to
   * {@link GcConfig#pinsRetryAttempts()} reads {@link GcConfig#pinsRetryDelay()} apart. The read
   * itself lives in {@link GcPins} since ticket qits-2138, because the artifacts cleanup doors read
   * the same four sources and must judge them the same way; the step, its id, its name, its peer and
   * its (empty) edges stay here.
   */
  private StepDefinition pinStep(GcPins.Source source) {
    return new StepDefinition(
        source.stepId(),
        source.stepName(),
        source.target(),
        List.of(),
        context ->
            GcPins.read(
                context.peers(),
                source,
                config.pinsRetryAttempts(),
                config.pinsRetryDelay(),
                sleeper));
  }

  /**
   * {@code pins.mirror-images}: qits-maintenance's image pins, read the way every pin read is
   * ({@link GcPins#read} — judged as a keep-set, a 503 asked again), and then held to one more
   * rule: the answer must be a NON-EMPTY array. Anything else is a FAILED read, so {@link
   * #mirrorSweep} sends no {@code pins} rather than an empty set qits-mirror would refuse (400) or a
   * shape it cannot read.
   */
  private StepResult mirrorImagePins(RunContext context) {
    StepResult read =
        GcPins.read(
            context.peers(),
            PeerTarget.MAINTENANCE,
            MIRROR_IMAGE_PINS_PATH,
            answer -> GcSummaries.mirrorImagePins(answer.json()),
            config.pinsRetryAttempts(),
            config.pinsRetryDelay(),
            sleeper);
    if (read.status() != RunStatus.SUCCEEDED) {
      return read;
    }
    JsonNode pins = read.answer().json();
    if (pins == null || !pins.isArray() || pins.isEmpty()) {
      return new StepResult(
          RunStatus.FAILED,
          read.call(),
          read.answer(),
          null,
          read.call().url()
              + " answered no image pins; an empty or non-array image pin set is not a pin set",
          null);
    }
    return read;
  }

  /**
   * {@code mirror.sweep}:
   *
   * <pre>{@code {"pins":{"images":<the pins.mirror-images answer, verbatim>}, "dryRun":…}}</pre>
   *
   * <p>or, when that read FAILED, {@code {"dryRun":…}} alone — {@code pins} ABSENT, which qits-mirror
   * reads as "judge tags by the window", the fail-safe it keeps for exactly this case. The row then
   * says so: the summary (or the error, when the sweep itself failed) carries {@code sent without
   * image pins (pins.mirror-images failed: <why>)}.
   *
   * <p><b>The failure is asked of the context, not inferred from the answer.</b> The executor records
   * a FAILED step's answer too, and a 503's body is JSON; with no edge to keep it away, only {@link
   * RunContext#failure} tells a pin set from an error document.
   */
  private StepResult mirrorSweep(RunContext context) {
    ObjectNode body = JSON.createObjectNode();
    Optional<String> failure = context.failure(PINS_MIRROR_IMAGES);
    Optional<JsonNode> images =
        failure.isPresent()
            ? Optional.empty()
            : context.answer(PINS_MIRROR_IMAGES).filter(n -> n.isArray() && !n.isEmpty());
    images.ifPresent(pins -> body.putObject("pins").set("images", pins));
    body.put("dryRun", context.dryRun());
    StepResult result =
        StepResult.of(
            context
                .peers()
                .post(
                    PeerTarget.MIRROR,
                    MIRROR_SWEEP_PATH,
                    body.toString(),
                    config.mirrorSweepCallTimeout()),
            answer -> GcSummaries.mirrorSweep(answer.json()));
    if (images.isPresent()) {
      return result;
    }
    String absent =
        "sent without image pins ("
            + failure
                .map(error -> PINS_MIRROR_IMAGES + " failed: " + error)
                .orElse(PINS_MIRROR_IMAGES + " gave no image pins")
            + ")";
    return result.status() == RunStatus.SUCCEEDED
        ? new StepResult(
            result.status(),
            result.call(),
            result.answer(),
            absent + "; " + result.summary(),
            result.error(),
            result.skip())
        : new StepResult(
            result.status(),
            result.call(),
            result.answer(),
            result.summary(),
            result.error() + "; " + absent,
            result.skip());
  }

  /**
   * The pin set, as qits-artifacts takes it:
   *
   * <pre>
   * {"pins": {"deployments":      &lt;the deployments answer, verbatim&gt;,
   *           "dependencies":     &lt;the maintenance answer, verbatim&gt;,
   *           "workspaceLaunches":&lt;the workspaces answer, verbatim&gt;,
   *           "projectLaunches":  &lt;the projects answer, verbatim&gt;,
   *           "ciDaemon":         {}}}
   * </pre>
   *
   * <p><b>Verbatim means the bytes the peer sent.</b> Each member is the other service's whole
   * response document, re-embedded rather than re-shaped: the four contracts belong to
   * qits-platform-deployments, qits-platform-maintenance, qits-workspaces and qits-projects, and a
   * projection here would be a fifth copy of them to keep in step. {@code ciDaemon} is the retired
   * qits-ci member, always {@code {}} ({@link GcPins#RETIRED_CI_DAEMON}).
   *
   * <p><b>A member this run could not read is ABSENT, not null.</b> qits-artifacts reads a missing
   * member as that pin source being unanswered, which makes the plan not executable and aborts a
   * sweep — the fail-closed rule, unchanged. In practice the edges mean this step never runs
   * without all four, so the absent case is the belt.
   */
  private static String pinsBody(RunContext context) {
    return GcPins.pinsBody(context::answer);
  }

  /**
   * The four pin answers, re-embedded verbatim under the names qits-artifacts (and the githost's
   * tag sweep) take them by. Shared by every step that sends the whole pin set
   * rather than a single source of it — and, since ticket qits-2138, with the artifacts cleanup
   * doors: the members are {@link GcPins#pinsObject}'s, so the four lines live in exactly one place.
   */
  private static ObjectNode pinsObject(RunContext context) {
    return GcPins.pinsObject(context::answer);
  }

  /**
   * The host image request:
   *
   * <pre>{@code {"dryRun":…, "minAge":"PT6H", "keep":[…], "keepPrefixes":[…]}}</pre>
   *
   * <p><b>The keep-set is the deployments pin answer, translated into local tags.</b> A deployment
   * pins {@code (applicationName, shas)}; the tag the host carries for one is
   * {@code qits/<applicationName>:<sha>} — the spelling {@code .config/qits/ci-post-receive.yml}
   * pushes and the deployer pulls. The prefixes beside it are configuration: build images and the
   * native toolchain image, which no deployment pins and an age rule condemns first.
   *
   * <p>A pin answer this run could not read leaves {@code keep} EMPTY — but this step never runs in
   * that case, because {@code pins.deployments} is its declared dependency and a failed dependency
   * skips it. The two together are why an empty keep-set can never reach qits-containers.
   */
  private String imagesBody(RunContext context) {
    ArrayNode keep = JSON.createArrayNode();
    context
        .answer(PINS_DEPLOYMENTS)
        .ifPresent(
            answer -> {
              for (JsonNode pin : answer.path("pins")) {
                String application = pin.path("applicationName").asText(null);
                if (application == null || application.isBlank()) {
                  continue;
                }
                for (JsonNode sha : pin.path("shas")) {
                  String value = sha.asText(null);
                  if (value != null && !value.isBlank()) {
                    keep.add("qits/" + application + ":" + value);
                  }
                }
              }
            });

    ObjectNode body = JSON.createObjectNode();
    body.put("dryRun", context.dryRun());
    body.put("minAge", config.imageMinAge().toString());
    body.set("keep", keep);
    ArrayNode prefixes = JSON.createArrayNode();
    config.imageKeepPrefixes().forEach(prefixes::add);
    body.set("keepPrefixes", prefixes);
    return body.toString();
  }

  /**
   * The branch sweep request:
   *
   * <pre>{@code {"dryRun":…, "repositories":[{"id","name","mainBranch"}…], "keepPrefixes":[…]}}</pre>
   *
   * <p><b>A projection this time, not the verbatim document</b> — the request shape belongs to
   * qits-workspaces' own contract ({@code SweepRepository}), so the catalogue rows are respelled
   * into it rather than re-embedded; the three fields are exactly what the sweep judges by. Unlike
   * the artifacts sweep, this one runs on a dry run too: qits-workspaces judges identically and
   * deletes nothing, so the nightly dry figures are real figures.
   */
  private String branchesBody(RunContext context) {
    ArrayNode repositories = JSON.createArrayNode();
    context
        .answer(REPOS_CATALOGUE)
        .ifPresent(
            answer -> {
              for (JsonNode row : answer.path("repositories")) {
                String id = row.path("id").asText(null);
                if (id == null || id.isBlank()) {
                  continue;
                }
                ObjectNode repository = repositories.addObject();
                repository.put("id", id);
                repository.put("name", row.path("name").asText(""));
                repository.put("mainBranch", row.path("mainBranch").asText(""));
              }
            });
    ObjectNode body = JSON.createObjectNode();
    body.put("dryRun", context.dryRun());
    body.set("repositories", repositories);
    ArrayNode prefixes = JSON.createArrayNode();
    config.branchKeepPrefixes().forEach(prefixes::add);
    body.set("keepPrefixes", prefixes);
    return body.toString();
  }

  /**
   * The tag-decommission request:
   *
   * <pre>{@code {"dryRun":…, "pins": {"deployments":…, "dependencies":…, "ciDaemon":{},
   * "workspaceLaunches":…, "projectLaunches":…}}}</pre>
   *
   * <p><b>The same {@code pins} object {@link #pinsBody} sends, built by {@link #pinsObject} so the
   * four lines live once.</b> A git tag can be the thing any one of the four protects — a sha a
   * deployment still serves, a version a manifest references, an image a launch would pull — so
   * qits-projects is handed every source rather than one.
   * A member this run could not read is simply absent, the same fail-closed discipline as the
   * artifacts plan — but this step never runs with one missing, because all four pin reads are its
   * declared dependencies.
   */
  private String tagsSweepBody(RunContext context) {
    ObjectNode body = JSON.createObjectNode();
    body.put("dryRun", context.dryRun());
    body.set("pins", pinsObject(context));
    return body.toString();
  }

  /**
   * The service-client sweep:
   *
   * <pre>{@code {"dryRun":…, "claims": <the claims read's "claims" array, verbatim>}}</pre>
   *
   * <p><b>Verbatim, the same discipline as {@link #pinsBody}</b>: the claim rows are
   * qits-deployments' contract and qits-idp reads them as such, so they are re-embedded rather than
   * re-shaped into a list of ids here.
   *
   * <p><b>Never an empty list.</b> The edge already skips this step when the read FAILED; this is
   * the other half — a read that answered with no claims (or none this run could parse) is refused
   * before a request exists, because to qits-idp an empty claim set reads as "nothing is claimed".
   * qits-idp answers 400 to one as well, and a refusal here is the belt that does not depend on it.
   */
  static StepResult serviceClients(RunContext context) {
    JsonNode claims =
        context.answer(CLAIMS_IDP_CLIENTS).map(answer -> answer.get("claims")).orElse(null);
    if (claims == null || !claims.isArray() || claims.isEmpty()) {
      return StepResult.refused(
          CLAIMS_IDP_CLIENTS
              + " answered no claims; an empty claim set is never sent, because it would leave"
              + " every service client unclaimed");
    }
    ObjectNode body = JSON.createObjectNode();
    body.put("dryRun", context.dryRun());
    body.set("claims", claims);
    return StepResult.of(
        context.peers().post(PeerTarget.IDP, "/idp/api/gc/service-clients", body.toString()),
        answer -> GcSummaries.idpServiceClients(answer.json()));
  }

  /** {@code {"dryRun":…, "minAge":"PT24H"}} */
  private String volumesBody(RunContext context) {
    ObjectNode body = JSON.createObjectNode();
    body.put("dryRun", context.dryRun());
    body.put("minAge", config.volumeMinAge().toString());
    return body.toString();
  }

  /**
   * {@code {"dryRun":…, "keepStorageBytes":…, "builderKeepStorageBytes":…}}
   *
   * <p><b>Two budgets, because the two caches are not the same kind of thing.</b>
   * {@code keepStorageBytes} is the host builder's — the cache every CI build warms and re-reads.
   * {@code builderKeepStorageBytes} is a {@code buildx_buildkit_*} container's, which is warmed once
   * while a machine is bootstrapped and then unread until the next bootstrap.
   *
   * <p>One number for both is what left a 13.7 GB bootstrap builder untouched every night: it was
   * smaller than the host budget, so a shared keep-storage never reached it. qits-containers falls
   * back to {@code keepStorageBytes} when the second field is absent, so sending it is safe against
   * a peer that predates it.
   */
  private String buildCacheBody(RunContext context) {
    ObjectNode body = JSON.createObjectNode();
    body.put("dryRun", context.dryRun());
    body.put("keepStorageBytes", config.buildCacheKeepBytes());
    body.put("builderKeepStorageBytes", config.builderCacheKeepBytes());
    return body.toString();
  }
}
