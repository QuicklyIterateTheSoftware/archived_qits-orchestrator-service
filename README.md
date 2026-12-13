# qits-platform-orchestrator

**Technical processes**: multi-step jobs that only send requests to other services and record what
happened. Three exist: `gc` — the platform's unified deletion run — and, since qits-2490, `scan` and
`sbom-check`, qits-maintenance's nightly manifest scans and SBOM check (see "The scan and SBOM check
processes").

It deletes nothing itself and holds no docker socket. Registry blobs, tags and manifests are
qits-artifacts' own GC engine; host images, orphan volumes and buildkit cache are qits-containers',
which is the component that holds the socket. This service reads the platform's pin set once, hands
it to every deleter, calls each owner's API in dependency order, and keeps the account.

Naming note: qits-containers' own docs call it "the container orchestrator". That word has two
meanings on the platform now; the containers repo keeps its prose, this service is "the
orchestrator" in navigation and in conversation.

The contract — routes, step ids, edges, request and response shapes — is pinned by
`qits-orchestrator-plan.md` in the qits-qits wrapper. Four repositories build against it.

## The gc process

Steps run in declaration order. An edge is a requirement, not an ordering hint: a **failed** step
marks every transitive dependent SKIPPED, while independent steps still run. A step the process
**chose** not to make — `artifacts.sweep` on a dry run — is a satisfied dependency, not a failure,
so what comes after it still runs.

| id | target | call | depends on |
|---|---|---|---|
| `usage.before` | containers | `GET /containers/api/gc/usage` | — |
| `artifacts.usage.before` | artifacts | `GET /artifacts/api/store/summary` | — |
| `pins.deployments` | deployments | `GET /deployments/api/pins` | — |
| `pins.dependencies` | maintenance | `GET /maintenance/api/pins` | — |
| `pins.workspaces` | workspaces | `GET /workspaces/api/pins` | — |
| `pins.projects` | projects | `GET /projects/api/pins` | — |
| `pins.mirror-images` | maintenance | `GET /maintenance/api/pins/images` — FAILED when the answer is not a non-empty array | — (and nothing depends on it) |
| `artifacts.plan` | artifacts | `POST /artifacts/api/gc/plan {pins}` | pins.deployments, pins.dependencies, pins.workspaces, pins.projects |
| `artifacts.sweep` | artifacts | `POST /artifacts/api/gc/sweep {pins}` — SKIPPED `dry run` on a dry run | artifacts.plan, pins.deployments, pins.dependencies, pins.workspaces, pins.projects |
| `containers.images` | containers | `POST /containers/api/gc/images` | pins.deployments |
| `containers.volumes` | containers | `POST /containers/api/gc/volumes` | usage.before |
| `containers.build-cache` | containers | `POST /containers/api/gc/build-cache` | usage.before |
| `repos.catalogue` | githost | `GET /githost/api/repository-records` (the githost owns the repository rows, qits-3387) | — |
| `branches.sweep` | workspaces | `POST /workspaces/api/gc/branches {dryRun, repositories, keepPrefixes}` | repos.catalogue |
| `tags.sweep` | githost | `POST /githost/api/gc/tags {dryRun, pins}` | pins.deployments, pins.dependencies, pins.workspaces, pins.projects, repos.catalogue |
| `claims.idp-clients` | deployments | `GET /deployments/api/claims/idp-clients` | — |
| `idp.service-clients` | idp | `POST /idp/api/gc/service-clients {dryRun, claims}` — FAILED, no request, when the read answered no claims | claims.idp-clients |
| `mirror.sweep` | mirror | `POST /mirror/api/gc/sweep {pins: {images}, dryRun}` — `{dryRun}` alone when `pins.mirror-images` failed | — |
| `artifacts.usage.after` | artifacts | `GET /artifacts/api/store/summary` | artifacts.sweep |
| `usage.after` | containers | `GET /containers/api/gc/usage` | artifacts.sweep, containers.images, containers.volumes, containers.build-cache |
| `toggles.retirement` | toggles | `POST /toggles/api/retirement/runs` — `?dryRun=true` on a dry run | — (and nothing depends on it) |

**The pins are read once and handed on.** `artifacts.plan` and `artifacts.sweep` send

```json
{"pins": {"deployments":       <the deployments answer, verbatim>,
          "dependencies":      <the maintenance answer, verbatim>,
          "workspaceLaunches": <the workspaces answer, verbatim>,
          "projectLaunches":   <the projects answer, verbatim>,
          "ciDaemon":          {}}}
```

qits-artifacts uses these instead of its own HTTP readers; a missing member means that source is
unanswered, which makes the plan not executable and aborts a sweep. The readers moved here because
this is the one component holding an idp client for every peer — theirs had no credential and were
401-ing.

**`ciDaemon` is always `{}`: qits-ci is retired, and `pins.ci` went with it** (qits-3874). The step
read qits-ci's daemon ladder (`GET /ci/api/daemon`), the `qits-ci-daemon` versions qits-ci was
rolling out. qits-3382 retired qits-ci and that daemon, so from 2026-12-11 the read failed with a
ConnectException on every run — and since every deleter depends on every pin read, every deleter
but the mirror's (which has its own pins) was skipped on every run. The read is gone because what it pinned is needed by nothing: it kept only
qits-ci's own daemon versions, and a daemon any manifest still carries is kept by `pins.dependencies`
(its `daemon` ecosystem). The member is not gone, because both receivers of the `pins` object still
require it: the githost's tag sweep answers 400 to a body without `ciDaemon`, and qits-artifacts reads
an absent member as an unanswered source and refuses. `{}` is a ladder naming no daemon, which both
read as "nothing is pinned here". It goes, here alone, once both stop requiring it — each ignores a
member it does not know. Until qits-artifacts-goservice re-records its supplied-pins states with `{}`
there, the consumer pact rows for `planGcWithSuppliedPins`, `sweepGc` and
`planGcRepositoriesWithSuppliedPins` stay out of the qits-artifacts pact and report what they need
(`GcContract.retiredCiDaemon`). Runs recorded before the removal still carry a `pins.ci` row.

**Three of the four sources are CONSUMPTION rather than deployment**, and that is why the first
could not stand in for them: nothing deploys the library a pom pins, and nothing deploys the
workspace image a person's next click pulls. `pins.dependencies` is what every repository's main
still references in its manifests (qits-platform-maintenance). Before it was read, all that kept
such a version alive was how recently somebody happened to ask for it.

**Four sources, and no two are the same claim.** `pins.deployments` is what serves right now,
`pins.dependencies` what source still references, and
`pins.workspaces` / `pins.projects` what a launch pulls TODAY, answered by the service that would do
the pulling out of the config it is actually running with. Image versions come from each service's
own config, built from its pom, so each launching service answers for itself. (`pins.images`, the
configured versions from qits-configuration, was removed in qits-1176: that service no longer holds
image names.) Both launch reads ride peers this process already drives — no new target url, no new oidc client, only a second path on a
socket that was already open.

**The registry plane is measured too, and it has its own pair.** `artifacts.usage.before` and
`artifacts.usage.after` read `GET /artifacts/api/store/summary` — `diskTotalBytes`, `ociUnionBytes`,
`docsBytes`, `sbomBytes` — because a registry blob is a row and a file in qits-artifacts' own store
and `docker system df` cannot see one of them. A run whose whole receipt was the docker read
reported a platform that was not growing while the registry did: the 2026-09-04 storage incident was
50 GB nobody's receipt showed. The after-step hangs off `artifacts.sweep` alone, so a container
prune that failed still leaves the registry's own before-and-after in the run.

**There is no `configuration.entries` step any more** (epic qits-765). It asked qits-configuration
to delete entries of retired keys; that service is retired and nothing reads its store, so the step
and the `configuration` peer went with it. Runs recorded before the removal still list a
`configuration.entries` row: a stored step row carries its own id, name, target and edges, so an old
run reads back unchanged.

**`idp.service-clients` deletes service clients nothing claims** (qits-878). qits-deployments
provisions a qits-idp client for every application declaring an `idp:client` resource, and is the
one service that knows which client ids are still claimed; `claims.idp-clients` reads them and the
sweep hands the `claims` array to qits-idp verbatim, which judges what is unclaimed, what is still
in its grace window and which client is the caller. A failed read skips the sweep (the edge); a read
that answered ZERO claims is refused in the body rather than sent, because an empty claim set would
condemn every service client — this service's own included. It runs on a dry run too (qits-idp
honours the flag) and frees no disk, so it hangs off neither `usage.after` plane. qits-idp is
reached with the same `qits` bearer as every other peer.

**`tags.sweep` decommissions git tags, on the platform's git host and its backup twin alike.**
The githost owns both addresses, so it is the one asked (qits-3841; it was qits-projects'
`POST /projects/api/gc/tags` until that route was removed), carrying the same `{"pins": {...}}` object `artifacts.plan` sends — every one of the four sources, because a tag
can be the thing any of them protects: a sha a deployment still serves, a version a manifest
references, or an image a launch would pull. `repos.catalogue` is its iteration set, the same role
it plays for `branches.sweep`. All six are fail-closed edges: an unread pin or an unread catalogue
skips the sweep before its body is built. It frees no disk either, so it is not a `usage.after`
dependency, and it runs on a dry run too. This is also the one call slow enough to need its own
budget: `qits.orchestrator.gc.tags-sweep-call-timeout` (15 minutes, PeerClient's four-argument
`post`) rather than the shared `qits.orchestrator.gc.call-timeout` (2 minutes) every other step
uses, because walking the whole catalogue and pushing a decommissioning commit per affected
repository to GitHub is a different order of call than one store's own read or write.

**`mirror.sweep` is qits-mirror's eviction, and the gc run is its only clock** (qits-2253). The
mirror's own eviction cron is gone. Its mirrored image TAGS are kept by pins: the image versions
every repository's manifests still name, which qits-maintenance answers at `GET
/maintenance/api/pins/images` and `pins.mirror-images` reads with the same 503 retry as every pin
read. The sweep sends that answer verbatim, `{"pins": {"images": <answer>}, "dryRun": …}`, and
qits-mirror judges the tags; everything else it caches is its own rules'. The read is deliberately
**not** one of the four pin sources: it guards the mirror alone, so it gates no other deleter, it is
in no `pins` object qits-artifacts or qits-projects receives, and its failure halts nothing. Nor
does `mirror.sweep` wait on it — when the read fails (a 503 after every retry, any other status, an
unreadable or empty answer) the sweep still runs, sending `{"dryRun": …}` with no `pins`, which
qits-mirror answers with its old access-window rule for tags; the sweep's row then says `sent
without image pins (pins.mirror-images failed: <why>)`. It runs on a dry run too (qits-mirror
honours the flag), and a mirror that fails is a FAILED row that stops no other store's step. The
sweep runs synchronously inside the request, so it has the longest budget of all:
`qits.orchestrator.gc.mirror-sweep-call-timeout` (30 minutes), and qits-mirror answers an
overlapping sweep 409, so a timed-out call never doubles the work. `pins.mirror-images` is not
`pins.images`: that id was qits-configuration's, retired by qits-1176.

**`toggles.retirement` is the clock of qits-toggles' retirement run** (epic qits-2542, qits-2703).
qits-toggles reads every deployed consumer's pact itself, from qits-maintenance, and files a
MAINTENANCE ticket "remove toggle `<slug>`" for every declared toggle none of them has used for three
days; it comments on and drops the ticket of a toggle that is used again. The decision and the ticket
are qits-toggles', the owner of the toggles; this step decides nothing and only quotes the report
(filed, kept, dropped, used, failed). It deletes nothing, so it has no edge and nothing depends on
it, and it is the **last** step: it frees no disk either measurement could see, and a slow pact read
behind it then delays no deleter. A dry run asks for a dry retirement run, `?dryRun=true`, which files
and records nothing; a real run sends the bare path. A failure — qits-toggles answers 502 when its
pact read failed, having filed nothing — is a FAILED row and a FAILED run that has cost no other
store its step.

**Only what needs a pin waits for one.** `containers.build-cache` hangs off `usage.before`, not
off the image sweep: a prune has no keep-set, so a broken pin read must not cost the platform the
largest reclaim of the night. Declaration order still runs it after the image sweep.

**The image keep-set** is every deployment pin as a local tag, `qits/<applicationName>:<sha>`, plus
`qits.orchestrator.gc.image-keep-prefixes`. Fail-closed is the edge: a pin read that failed skips
the image sweep, so an empty keep-set can never reach qits-containers.

**The branch sweep is the same pin pattern, one store further out.** The repository catalogue is
the sweep's iteration set, read here because this component holds the credential, and handed to
qits-workspaces — which owns branch semantics and refuses on its own authority: the main branch,
`environment/*` and anything an active workspace stands on are never candidates, whatever the
request says. `qits.orchestrator.gc.branch-keep-prefixes` can only widen that. A failed catalogue
read skips the sweep; `usage.after` does not wait for it, because deleted refs free no docker disk.
Unlike the registry sweep, the branch sweep runs on a dry run too — qits-workspaces judges
identically and deletes nothing, so the dry figures are real figures.

**Dry run** still calls every peer — each one plans instead of deleting — so its figures are real
figures. Only `artifacts.sweep` is skipped outright, because qits-artifacts' sweep has no dry mode,
and `usage.after` still runs behind it: that skip is policy, not breakage.

### What starts a run

Three things, and none of them adds a step — the run is the same run whatever asked for it. `trigger`
on the row says which, as `manual`, `scheduled` or `event`.

| trigger | what it is | gates |
|---|---|---|
| `manual` | a person pressed Run now, or a machine posted `POST /processes/gc/runs` | none — a person is the decision, and the request carries its own `dryRun` |
| `scheduled` | the cron, 03:00 UTC (`schedule/GcSchedule`) | `gc.enabled`; deletes unless `gc.dry-run` |
| `scheduled` | for `scan` and `sbom-check`: their crons, 00:30 and 02:15 UTC (`schedule/ScanSchedule`, `schedule/SbomCheckSchedule`) | `scan.enabled` / `sbom-check.enabled`; never dry (qits-2490) |
| `event` | **a deployment went live** (`bus/DeploymentActiveListener` → `schedule/GcDeployTrigger`) | `gc.enabled` and `gc.deploy-trigger.enabled`; **never** dry |

**The cron is a backstop now rather than the policy.** A clock is a guess about when there is
something to collect; a deployment is the fact — it is the moment the image the predecessor container
ran, and every registry identity the release it carried superseded, stop being referenced by
anything. Until those bytes had a trigger of their own they waited for 03:00 the next day for no
reason but the schedule.

**A deployment wave is one run, not eight.** The trigger is a **trailing-edge debounce**: each
`DeploymentActive` moves the pending run to `gc.deploy-trigger.quiet-period` (PT10M) from now, so a
platform release rolling several applications collapses into ONE run that fires after the last of
them — and that run then drains what the whole wave superseded, registry identities and host images
together, in a single pass. Firing on the leading edge would plan against a platform still being
deployed and have the seven behind it refused as already-active.

**A busy executor re-arms rather than loses the wave.** `RunStore.open` refuses a second run of a
kind inside its own opening transaction; that refusal is the ordinary case for a long run, so it is a
DEBUG line and the wave is parked for another quiet period.

The bus side is one durable consumer, `orchestrator-gc-on-deploy`, initialized at the **head** of the
log — replaying from the epoch would arm a collection for every deployment this platform has ever
made. It is the only event this service consumes.

### What it publishes (qits-2472)

Two events, so a page can follow a run without polling `GET /runs/{id}`. Neither carries a body or
a summary: they say what moved and when, and the API stays the account.

| event | when | payload |
|---|---|---|
| `ProcessRunChanged` | once `RUNNING` when the run opens, once `SUCCEEDED` / `FAILED` when it closes | `kind`, `runId`, `status`, `trigger` (`manual` / `scheduled` / `event`), `dryRun`, `startedAt`, `finishedAt` (null while `RUNNING`), `changedAt` |
| `ProcessRunStepChanged` | `RUNNING` when a step starts, then its terminal `SUCCEEDED` / `FAILED` / `SKIPPED` | `kind`, `runId`, `stepId`, `status`, `changedAt` |

The envelope's `occurredAt` is `changedAt`. A step a failure skipped never started, so it gets its
terminal `SKIPPED` alone; a step skipped by policy (a dry run's `artifacts.sweep`) did start, and
gets both. One run's events are in order: the opening, then each step in declaration order, then
the close.

**Each is published after the store write that made it true returned**, never inside it, and a
write that threw announces nothing — a run whose close could not be written gets no terminal event,
because its row still says `RUNNING`. **An announcement can never break a run**: anything thrown out
of it is a WARN and the run carries on, because the executor must never throw.

## The scan and SBOM check processes (qits-2490)

qits-maintenance's nightly chores, which were crons inside qits-maintenance with nothing but a log
line to show for a failed night. Run here they get a run history, Run now and the run events like
gc. Both call one qits-maintenance door per step with this service's `qits:system` bearer, and
**neither has a dry run** — the doors have no such mode — so `dryRunnable` is false on `GET
/processes` and a start with `{"dryRun": true}` is a 400.

**`scan`** ("Manifest scan"), 00:30 UTC:

| step | target | call | depends on |
|---|---|---|---|
| `internal.request` | maintenance | `POST /maintenance/api/scans {"scope":"INTERNAL"}` → 202 `{id}`; FAILED on a 2xx without an id | — |
| `internal.follow` | maintenance | `GET /maintenance/api/scans/{id}` every `scan.poll-interval` until it ends | internal.request |
| `external.request` | maintenance | `POST /maintenance/api/scans {"scope":"EXTERNAL"}` | — |
| `external.follow` | maintenance | the same read of the external scan | external.request |

A follow is SUCCEEDED when the scan is, FAILED with the scan's own `message` when it FAILED, and
FAILED saying so when the scan is still `REQUESTED`/`RUNNING` after `scan.follow-timeout` — the scan
itself is left to qits-maintenance. A read that fails (a status, an unreachable peer) ends the follow
at once. The row keeps the last read. **External does not depend on internal**: a broken internal
scan says nothing about the external registries; declaration order alone runs it second, which is
what replaced the old 30 minutes between the two crons. A scan the orchestrator requested is
`trigger=MANUAL` in qits-maintenance's `mt_scan` (the door takes no trigger); the run here records
SCHEDULED or MANUAL.

**`sbom-check`** ("SBOM check"), 02:15 UTC: one step, `check` — `POST
/maintenance/api/sbom-check/runs` with no body. The door is synchronous: it answers 202 with the
report it stored (`{ranAt, filed, entries[], warnings[], tickets[]}`) once the whole check is done,
and 502 when qits-artifacts could not be asked (a FAILED step). The call has its own read timeout,
`sbom-check.call-timeout`. The summary reads the report: versions without a usable SBOM, open
tickets, warnings, and "report only" when qits-maintenance filed nothing.

The single run worker serialises every kind, so a long scan delays a manual gc: scans at 00:30, the
check at 02:15 and gc at 03:00 keep out of each other's way.

## API

Under `/orchestrator/api`. Every route takes `qits:admin` (a person, via qits-gateway's
`X-Qits-User` / `X-Qits-Roles`) or `qits:system` (a machine, via a bearer). Every `GET` also takes
`qits:agent` (a commissioned agent), and so does starting a run — of `gc` only: an owner decided a
`qits:agent` caller may start a gc run, dry-run or real, the same as the other two roles, and a
process says whether it is open to agents (`TechnicalProcess.agentStartable()`, gc alone). A
`qits:agent` caller holding no other admitted role asking for a `scan` or `sbom-check` run is a 403
(qits-2490). There is no anonymous route. `qits:admin-agent` (an ADMIN workspace's own coding-agent
container) is admitted everywhere `qits:admin` is, for now (qits-628 follow-up), and so is
`qits:desk-admin` (epic qits-1621), wherever `qits:admin-agent` is.

```
GET  /processes                      → [{kind, name, description,          listProcesses
                                         dryRunnable,
                                         steps:[{id, name, target, dependsOn[]}]}]
GET  /processes/{kind}/runs?limit=20 → [{id, kind, trigger, dryRun, status, listProcessRuns
                                         startedAt, finishedAt, summary}]
POST /processes/{kind}/runs {dryRun} → 202 {id}   400 dry run of a kind with none
                                     403 qits:agent, kind not open to it
                                     404 unknown kind   409 one is active  startProcessRun
GET  /runs/{id}?bodies=true          → the run above, plus                 getProcessRun
                                        steps:[{id, name, target, dependsOn[], status,
                                                startedAt, finishedAt, httpStatus,
                                                request:{method, url, body},
                                                response, responseBytes, error, summary}]
GET  /runs/{id}/steps/{stepId}       → one of those steps, bodies included getProcessRunStep
                                        404 unknown run, or a step it does not hold
```

The right-hand names are each operation's declared `operationId` (ticket qits-2359), what a
generated client names its methods by and what the golden masters record under.

- `status` is `PENDING`, `RUNNING`, `SUCCEEDED`, `FAILED` or `SKIPPED`. A run is only `RUNNING`,
  `SUCCEEDED` or `FAILED`, and it is `FAILED` if any step is — a skip does not fail it. **Two kinds
  of skip share one status**: `error: "dry run"` is the process choosing not to call, and
  `error: "skipped: <step> failed"` is the consequence of a failure. Only the second cascades; the
  `error` text is what tells them apart on the wire.
- `trigger` is `manual` or `scheduled`.
- **`request.body` and `response` are STRINGS carrying JSON text**, not embedded objects. A
  response is stored as the bytes that arrived, bounded at 1 MiB with a truncation marker past it —
  and a truncated document is not parseable JSON, so it could not live in an object-typed field. A
  client parses the string and copes with one that does not parse.
- A run's `summary` is one line per step, joined; a step's is one line read out of that peer's own
  answer.
- `POST` answers 202 and does not wait. A gc run is minutes of somebody else's pruning; the client
  polls `GET /runs/{id}` every two seconds while it is `RUNNING`.
- **`bodies=false` drops every step's `request.body` and `response`** and keeps the rest — the
  request's method and url, and `responseBytes`, the stored response's size in UTF-8 bytes (null
  when nothing was stored), which both modes carry. A client polling a `RUNNING` run asks for it
  body-less and reads one step's bodies from `GET /runs/{id}/steps/{stepId}` when somebody opens
  it; `stepId` is the definition's step id (`artifacts.plan`). The default is `true`, the answer
  this door always gave.

### The artifacts cleanup listing (qits-2138)

qits-artifacts-frontend's repository listing judges every repository against the platform's pin
set, and the four services that answer it are private while qits-artifacts is public, so it cannot
read them. This door reads the pins exactly as a gc run's `pins.*` steps do (`process/gc/GcPins`,
one copy for both: same peers, same keep-set judgement, same 503 retry, an unreadable source ABSENT
from the body) and hands them to qits-artifacts' supplied-pins listing. The answer is
qits-artifacts' status and body verbatim; only a qits-artifacts that could not be asked is this
service's `502 {"message"}`. The roles are `POST /processes/{kind}/runs`' five.

```
GET  /artifacts/repositories                     → POST /artifacts/api/gc/repositories {pins}
```

The per-repository plan and sweep doors are gone (qits-2477): only the landing app's cleanup page
used them, and the daily gc does that work.

The document is at `/orchestrator/q/openapi`, the browsable UI at `/orchestrator/q/swagger-ui`, and
readiness at `/orchestrator/q/health/ready`. This service serves no UI; its page is in
qits-landing-app. The machine surface keeps its segment and is path-routed on every host.

## Configuration

Every key below is defaulted in the domain jar (`orchestrator/src/main/resources/META-INF/microprofile-config.properties`)
and overridable by environment without a rebuild.

| key | default | what it decides |
|---|---|---|
| `qits.orchestrator.targets.artifacts-url` | `https://registry.qits.${QITS_DOMAIN}` | where qits-artifacts is |
| `qits.orchestrator.targets.containers-url` | `https://containers.qits.${QITS_DOMAIN}` | where qits-containers is |
| `qits.orchestrator.targets.deployments-url` | `https://deployments.qits.${QITS_DOMAIN}` | where the deployer is |
| `qits.orchestrator.targets.projects-url` | `https://projects.qits.${QITS_DOMAIN}` | where the project launch pins are |
| `qits.orchestrator.targets.githost-url` | `https://githost.qits.${QITS_DOMAIN}` | where the repository catalogue (qits-3387) and the tag sweep (qits-3841) are |
| `qits.orchestrator.targets.workspaces-url` | `https://workspaces.qits.${QITS_DOMAIN}` | where branch semantics live |
| `qits.orchestrator.targets.maintenance-url` | `https://maintenance.qits.${QITS_DOMAIN}` | where the dependency pins are |
| `qits.orchestrator.targets.idp-url` | `https://idp.qits.${QITS_DOMAIN}` | where the service-client store is |
| `qits.orchestrator.targets.mirror-url` | `https://mirror.qits.${QITS_DOMAIN}` | where the pull-through caches are (qits-2253) |
| `qits.orchestrator.targets.toggles-url` | `https://toggles.qits.${QITS_DOMAIN}` | where the feature toggles are, for their retirement run (qits-2703) |
| `qits.orchestrator.gc.enabled` | `true` | whether the CLOCK may start a run |
| `qits.orchestrator.gc.cron` | `0 0 3 * * ?` | when it does: 03:00 every day |
| `qits.orchestrator.gc.time-zone` | `UTC` | the zone the cron is read in (the platform's convention) |
| `qits.orchestrator.gc.dry-run` | `false` | whether the SCHEDULED run may delete |
| `qits.orchestrator.gc.deploy-trigger.enabled` | `true` | whether a DEPLOYMENT may start a run |
| `qits.orchestrator.gc.deploy-trigger.quiet-period` | `PT10M` | how long after the LAST deployment of a wave that run fires |
| `qits.orchestrator.gc.image-keep-prefixes` | `qits/build-images/,qits/graalvmce-musl-builder` | tag prefixes no rule may condemn |
| `qits.orchestrator.gc.branch-keep-prefixes` | `environment/,release/` | branch prefixes the merged-branch sweep may never condemn (additive to qits-workspaces' own refusals); `release/` keeps an open release request's backing branch, which a fold equal to `main` makes look merged (qits-1167) |
| `qits.orchestrator.gc.image-min-age` | `PT6H` | the build-then-push grace for an image |
| `qits.orchestrator.gc.volume-min-age` | `PT24H` | the stop-then-start grace for a volume |
| `qits.orchestrator.gc.build-cache-keep-bytes` | `10737418240` | what the HOST buildkit cache may keep after a prune |
| `qits.orchestrator.gc.builder-cache-keep-bytes` | `1073741824` | what a `buildx_buildkit_*` BUILDER container may keep |
| `qits.orchestrator.gc.call-timeout` | `PT120S` | how long one peer call may take |
| `qits.orchestrator.gc.mirror-sweep-call-timeout` | `PT30M` | how long `mirror.sweep` alone may take: qits-mirror sweeps synchronously in the request |
| `qits.orchestrator.scan.enabled` | `true` | whether the CLOCK may start a scan run (qits-2490) |
| `qits.orchestrator.scan.cron` | `0 30 0 * * ?` | when it does: 00:30 every day |
| `qits.orchestrator.scan.time-zone` | `UTC` | the zone that cron is read in |
| `qits.orchestrator.scan.poll-interval` | `PT10S` | how often a follow step reads a queued scan |
| `qits.orchestrator.scan.follow-timeout` | `PT1H` | how long a follow waits on a scan still `REQUESTED`/`RUNNING` before it fails |
| `qits.orchestrator.sbom-check.enabled` | `true` | whether the CLOCK may start an SBOM check run (qits-2490) |
| `qits.orchestrator.sbom-check.cron` | `0 15 2 * * ?` | when it does: 02:15 every day |
| `qits.orchestrator.sbom-check.time-zone` | `UTC` | the zone that cron is read in |
| `qits.orchestrator.sbom-check.call-timeout` | `PT15M` | how long the check's one synchronous call may take |

**Two build-cache budgets, because the two caches are not the same kind of thing.** The host cache
is what every CI build warms and re-reads, so 10 GiB of it is kept — measured against a host sitting
at ~37 GB. A `buildx_buildkit_*` builder is a bootstrap-time cache: warmed once while a machine is
built, then unread until the next bootstrap, so it is pruned to 1 GiB. One number for both is what
left a 13.7 GB bootstrap builder untouched every night — it was smaller than the host budget, so a
shared keep-storage never reached it. qits-containers falls back to `keepStorageBytes` when
`builderKeepStorageBytes` is absent.

**Every peer at its own host** (qits-1423, feature qits-1406): `https://<label>.qits.<domain>`,
the label being the peer's `host:` in its own `.config/qits/deployments.yml` (`registry` for
qits-artifacts) or else its name without `qits-`. No environment label, no `<env>-qits-<app>:8080`
wire alias, no path — each step spells its peer's full path. `QITS_DOMAIN` has no default, so a
process without it refuses to start; `%dev`/`%test` keep the old dev-estate names as literals, and
`peer.EdgeAddressShippedConfigTest` pins the prod values. The tenant and the `qits` client dial the
idp at `https://idp.qits.<domain>/idp` the same way (`QITS_RESOURCE_IDP_URL` still wins for the
client).

**Outbound credentials** are ONE named oidc client, `qits` (epic qits-540 dossier, 'Plan (as of
2026-09-13)', C4). Its id, secret and idp address come from the deployer and nowhere else:
`.config/qits/deployments.yml` declares `resources: idp:client`, so qits-deployments provisions
this application's own qits-idp service client and injects `QITS_RESOURCE_IDP_URL`,
`QITS_RESOURCE_IDP_CLIENT_ID` and `QITS_RESOURCE_IDP_CLIENT_SECRET` (the shipped defaults are
qits-idp's host `https://idp.qits.<domain>/idp` and `dev-qits-orchestrator`). No configuration entry names any of
the three, and the old `QUARKUS_OIDC_CLIENT_ARTIFACTS_*` fallback is gone. A token is cut for the
PLATFORM rather than for one receiver — qits-idp puts `qits-platform` on every token it mints and
every peer accepts it — so one client and one audience serve all ten peers, and what this service
may do at a peer is decided by its roles.

One switch, `quarkus.oidc-client.qits.client-enabled`: shipped **true**, because every deployment
has the resource, and **false** under `%dev` and `%test`, so a suite or a local run never dials an
idp. Off, calls go out with the forward-auth pair alone (`X-Qits-User: qits-platform-orchestrator`,
`X-Qits-Roles: qits:system`), which every call carries regardless.

**The store** is its own PostgreSQL database, `qits_platform_orchestrator`, declared by
`resources: postgresql:db` in `.config/qits/deployments.yml` and handed over as
`QITS_RESOURCE_DB_URL` / `_USERNAME` / `_PASSWORD`. Two tables: `op_run` and `op_step`. It is the
only account of a deletion that exists on this platform — not a cache.

**A second database comes with the event bus**, `qits_platform_orchestrator_eventstream`, declared on
the same line as `postgresql:eventstream:…` and handed over as `QITS_RESOURCE_EVENTSTREAM_*`. It is
the qits-eventstream jar's outbox and claim tables, provisioned by the deployer on the next deploy.
`qits.eventstream.enabled=false` (`%dev`, `%test`) stops publishing, sweeping and dialling — never
the datasource, which Quarkus opens and migrates at boot regardless.

## Direct ingress (qits-3260)

The service serves `orchestrator.qits.<domain>` itself, with `qits-ingress-core`. No edge sits in front of
it. `deployments.yml` sets two keys:

| `deployments.yml` | What happens |
| --- | --- |
| `tls: wildcard` | The deployer hands over the platform certificate from qits-certificates. At run time the library turns on TLS on 443 (`certificate_reload: restart`), the gate on 8080 and 443, CORS, 421 for a TLS request to another name, and a 5 s shutdown delay. |
| `ingress: direct` | qits-dns points the name at the service. This is the only mode. |

**The gate** accepts a `qits-platform` JWT, a `qits_tok_` (as a bearer or a Basic password,
introspected at idp with this service's own idp client), `Basic oauth2:<JWT>` and a Basic client id
and secret. The routes always see `Authorization: Bearer <JWT>`, so `@RolesAllowed` judges as
before. Without a credential only `/orchestrator/q/health/*` answers, and the paths below; anything else is
401. If idp cannot be reached, the answer is 503. Inbound `X-Qits-*` headers are dropped unless the
caller holds a `qits:system` JWT.

**No anonymous path; session paths for swagger-ui.** `/orchestrator/q/swagger-ui` and
`/orchestrator/q/openapi` open with the `qits-session` cookie alone. The API
needs a bearer. Nothing on the platform calls this service server-side; its callers are people.

**What the native image resolves.** A native image reads `application.properties` (and
`META-INF/microprofile-config.properties`) at ordinal 0; the JVM build at 250. A line there for one
of the library's keys could hold in every test and not ship. `NativeConfigResolutionTest` resolves
the configuration the way the native image does and fails on such a line.

**Every caller, proven on 8080 and 443** (`ingress/IngressCallersTest`), in the credential form its
code sends:

| Caller | Credential | What the test does |
| --- | --- | --- |
| The landing app (`processes.operations.ts`) | a person's JWT, from the landing origin | CORS preflight and the process list, with the CORS answer headers |
| The `qits` CLI and its MCP service (`OrchestratorApi`) | a person's JWT; a `qits_tok_` in a container | the process list and one process's runs |
| A signed-in browser (`api-docs`) | `qits-session` cookie | swagger-ui and the API document; the API stays refused |
| The deployer's probe | none | `/orchestrator/q/health/ready`; everything else is 401 |

The gate's idp calls are in the idp pact, made by the library's own `IdpCalls` in
`IngressIdpPactTest`.

**Revert:** delete `tls: wildcard`, or set `QITS_INGRESS_TLS_ENABLED=false` with `qits deployments
settings set` and deploy again.

## Building and testing

```
./mvnw clean verify -Dquarkus.http.test-port=0
```

Green on a clone with **no docker and no credentials** — the suite spawns its own PostgreSQL from a
Maven artifact (zonky) and the peers are faked. It needs no node and no submodule.

`-Dquarkus.http.test-port=0` is not optional on the deployment host: Quarkus' default test port
8081 is the platform's own npm registry there.

Integration tests are skipped by default. `-DskipITs=false` runs them against the fast-jar —
`PackagedSurfaceIT`, and the five **user-story** classes that drive a whole gc run against an in-JVM
stand-in for all ten peers and emit `service/target/userstories/` (see `AGENTS.md`); `-Dnative`
builds the GraalVM binary (`.sdkmanrc` names `25.0.2-graalce`) and runs it against that.

The stories reach nothing outside the JVM they run in, so they need no docker and no credentials
either. Reading them is the fastest way to see what a run actually does:

```
./mvnw verify -DskipITs=false \
  "-Dit.test=TokenValidationBootstrapIT,GarbageCollectionRunIT,PeerFailureIT,RunHistoryIT,DeletionRefusalIT"
open service/target/userstories/index.html
```

The image is `docker/Dockerfile`, built from the repo root.
