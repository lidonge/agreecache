# Bugs found in the original code (commit cb25bd5) and how they were proven

"Repro" means a program run against the original code; "test" is the regression test in this branch.

| # | Bug | Repro against the original | Regression test now |
|---|-----|----------------------------|---------------------|
| 1 | `isOnChangings` was a plain `HashMap` written under per-key locks only | 8 threads setting 400k distinct keys: 95,264 updates lost and the writer threads hung in an infinite loop inside `HashMap` | `CenterTest.differentKeysCanChangeConcurrently` (center state now lives in per-key synchronized metadata in a `ConcurrentHashMap`) |
| 2 | `ICache.setPrepareDirty` dereferenced missing data: a client that registers while an agreement is pending threw `NullPointerException` | `Repro.r1`: NPE `Cannot invoke "IClientCacheData.setPrepareDirty(boolean)" because "data" is null` | `ClientCacheTest.prepareDirtyBeforeAnyDataDoesNotThrow` (the pending state is kept per key, independent of data) |
| 3 | One unresponsive client wedged the key forever: on ack timeout nothing re-sent and `onChanging` stayed true, so every later change was ignored | `Repro.r3`: after the late ack and a second source change, `agreementReached=false onChanging=true`, no new PREPARE sent | `CenterTest.consistencyFirstResendsToSilentClient...`, `...sourceUpdatesDuringStalledAgreementAreNotDroppedForever` |
| 4 | Agreement was a boolean flag: a client that acked cycle 1 but did not read, then looked during cycle 2, served the old version while another client already served the new one | `Repro.r4`: client A read `demo_3` (new), then client B read `demo_2` (old) | `ClientCacheTest.clientThatMissedAFlipNeverServesAnOutdatedEpochLater` (epochs replace the boolean) |
| 5 | A change reported while the key was dirty was dropped, so a reload that had read the old data was accepted and stayed forever | `Repro.r6`: source `new`, both clients serve `old`, no cycle ran | `ClientCacheTest.changeDuringReloadRejectsTheStaleLoad`, `StoreTransitionTest.changeWhileDirtyBumpsTicket...` (reload tickets) |
| 6 | The client that lost the reload race kept its own loaded value instead of the center's | code review | `ClientCacheTest.loserOfTheReloadRaceAdoptsTheWinnersValue` (`put` returns the winner) |
| 7 | A client whose prepare-dirty threw was silently *removed* from the members; it could keep serving the old value with no way to learn about the switch | code review (`createAsynCallbackable`, case `error`) | `CenterTest.consistencyFirstResendsToSilentClient...` (errors are retried, never evict) |
| 8 | Re-registering a name kept the old proxy object, so PREPARE_DIRTY went to a dead incarnation, and its acks still counted | code review (`registerClient`) | `CenterTest.reRegistrationReplacesTheProxyAndStaleAcksAreIgnored`, `ClientCacheTest.reRegisteredClientStartsEmpty` |
| 9 | A client registering during an agreement was not in the ack snapshot | code review | `CenterTest.lateJoinerMustAcknowledgeTheRunningCycle`, `StoreTransitionTest.registrationDuringPreparing...` |
| 10 | The agreement flag lived inside the cached value object, shared by center and clients, mutated in place, and lost when Caffeine evicted the value (maximumWeight 800 bytes via a JOL deep size) | code review | `CenterTest.evictedCenterValueRunsAnAgreementCycle...` (protocol state is separate from values; eviction counts as a change) |
| 11 | `AbstractClientCache.getLocker` returned the one shared locker for all keys (a global lock); `LockerByName` read a `HashMap` without a lock; `Simple*` caches were plain `HashMap`s | code review | covered by the randomized harness (8 clients, concurrent keys) |
| 12 | `sendToClientsSync` busy-waited with `wait(1000)` and a singleton `Timer` thread that was never stopped | code review | no thread blocks now; `CenterTest` timing tests |
| 13 | A client acknowledged without the lock that in-flight reads hold, so a read that started before the ack could still return the old value after agreement | design analysis | `ConsistencyRandomizedTest` (G1/G2 checker); the new fast path argues linearization at the `pendingFrom` read (protocol.md section 7) |

Removed rather than fixed: the Eureka/Feign `springdemo` (it only used the old API and would not compile against
the new one; it stays in the git history of `main`), `IterativeSizeFetcher` (JOL, JDK internals), the `multiCenter`
hook (superseded by the shared Valkey store), and the `IAsynListener` callback machinery (replaced by `CompletableFuture`).

## Round 2

* **Dead client stalls the key until manual unregister** (found in round 1, listed as a limitation): fixed with membership
  leases, see protocol.md section 6a. Tests: `LeaseTest` (fake clock), the lease runs of `ConsistencyRandomizedTest`
  (crashes, GC-style pauses and partitions with no manual unregister at all) and the negative control
  `checkerCatchesAClientThatServesPastItsLease`.
* **Reload stampede:** reads of a missing key were already single-flight inside one client (`ClaimTest.concurrentReadsInOneClientAreSingleFlight`);
  the center now also hands the reload of a dirty key to one client per epoch. At 64 clients, 10 ms source:
  64 source loads per flip before, 1 after (`ClaimTest.sixtyFourClientsLoadOnceWithTheClaimAndManyTimesWithout`).
* **Found while verifying on a real server:** Testcontainers 1.20.x cannot talk to Docker 29 (minimum API 1.44). The Valkey
  tests now use Testcontainers 2.0.2.
* **Platform note:** on macOS (Apple M4, JDK 25) `System.nanoTime` does not scale across threads (8.1 ns/call on one thread,
  329 ns/call on eight, standalone microbenchmark), so the lease check on the hit path costs far more under
  multi-threaded load there than on Linux. See the benchmark tables in the README.
