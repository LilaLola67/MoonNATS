# Changelog

## 0.4.5

- Ship the corrected native README example and check its code blocks in the packaged-module smoke test.

## 0.4.4

- Build and test with MoonBit 1.0.0-rc3+59b6157b9 and its matching core. Expose private-state handles as opaque types while retaining their public methods.
- Refresh the bundled core NOTICE and verify its full text in source, CLI and browser packages.
- Check the compiler version in CI and document the expected offline example output.

## 0.4.3

- Reclaim staged object chunks when metadata is explicitly rejected by the server or fails local publish validation. Surface failed cleanup with its upload NUID instead of silently ignoring it.
- Reconcile lost metadata replies against the stored upload identity before retiring the previous generation. Keep uncertain data and return an identifiable outcome if reconciliation fails, including an inconclusive 404.
- Protect the bounded metadata commit and old-generation cleanup from cancellation; retain cancellation cleanup while uploading data.
- Add native/JS real-server capacity, overwrite, cancellation and lost-reply regressions, with independent SDK checks of actual storage and contents.

## 0.4.2

- Complete KV history and object listing across partial fetch batches; preserve durable Consumer identity during updates and validate multi-page results.
- Make PushReader and KV Watch closure reject pending/queued reads, tolerate repeated cleanup and retry failed deletes. Clean up uncertain creates only when the server's delivery subject proves ownership.
- Add object metadata rename and Headers updates, preserve data chunks on failed uploads, and expose server modification times on reads, listing and watches.
- Drain service subscriptions when stopping, accept standard SemVer, validate and copy service/endpoint metadata, and include service descriptions.
- Align CLI --version with the protocol/module version; test CLI data paths and failed-download cleanup. Rotate authentication passwords during restart testing and isolate integration stores per run.
- Add an implementation/test coverage map, native/JS lifecycle fault cases and official-SDK metadata interoperability checks.

## 0.4.1

- Allow object and bucket links to replace existing links and reuse names of deleted objects or links, following NATS ADR-20. Preserve live regular objects and target validation.
- Cover both link APIs against seven destination states on native/JS, including release rollback, cross-kind replacement, watches, listing, invalid targets and sealed writes. Verify retargeted links and foreign deletion markers with the official Python SDK.
- Add a runnable object-release example and update the link compatibility documentation.

## 0.4.0

- Fix pull batches that receive terminal status before their in-transit data: honor server pending counts before unsubscribing, with a bounded deadline and TCP/WebSocket reordering regressions.
- Add bounded phase diagnostics for cluster failover, publication progress, client reconnects and server Consumer state. Retain failed test data and all repeated-round results.
- Gate election-period publishing on confirmation that the leader process has actually stopped.
- Reconcile load completion with the server ACK floor and zero pending counts. Exercise lost ACK confirmations without treating an uncertain reply as missing data.
- Run three independent full-load fault rounds in CI, including delayed fault injection and one dropped ACK confirmation, and retain phase evidence on failures.

## 0.3.9

- Serialize ConfigCache close with reads, snapshot loading and resynchronization. Reject recovery after closure and retain candidate Consumer handles across uncertain CREATE outcomes.
- Keep successful cleanup idempotent and retry failed deletions on later close calls.
- Add native/JS real-server cache lifecycle tests for concurrent/queued reads, 404 recovery, delayed CREATE and snapshot replies, cancelled recovery, failed cleanup and reconnect.

## 0.3.8

- Retain complete upstream license, copyright and NOTICE texts in the source package and browser/CLI distributions.
- Add verified release packaging with a standalone browser page, an embedded JS license banner and native CLI legal files.
- Check packaged notices in CI, reject stripped or altered legal files, and run shipped artifacts against a real NATS server.

## 0.3.7

- Serialize OrderedReader close with active reads and recovery. Reject reads after closure, wait for in-flight resets, and allow failed Consumer cleanup to be retried.
- Clean up an Ordered Consumer when creation fails or is cancelled.
- Add real-server native/JS regressions for pending and queued reads, concurrent close, 404 recovery, delayed CREATE replies, failed DELETE retries, cancellation and reconnect.

## 0.3.6

- Migrate all supported targets to MoonBit 1.0.0-rc1+3c0520448 and pin the compiler and core version in CI.
- Update derived-trait syntax and remove unused async imports.
- Adapt native TCP connections to the runtime's UInt16 port API after validating the endpoint range.
- Wait for current JetStream metadata peers before continuing cluster tests after node restarts.
- Verify real-server messaging, authentication, interoperability, package consumption and three-node failover with the new toolchain.
## 0.3.5

- Dispatch managed pull deliveries as they arrive with a shared message and byte budget. Keep batch fetch semantics for manual consumers.
- Validate publishing across stream leader loss and restart a killed worker after its durable business write and before ACK.
- Compare sparse, burst and mixed worker loads against 0.3.4 with a shared wire-level measurement of peak in-flight messages and bytes.

## 0.3.4

- Add opt-in JetStream publish retries bounded by the target stream's deduplication window. Report unknown publish outcomes when confirmation remains unavailable.
- Add bounded pull workers with confirmed ACK, delayed retry and termination outcomes, uncertainty reporting and a cooperative drain deadline.
- Demonstrate idempotent task processing with a persistent KV receipt. Verify lost publish and ACK replies, byte limits, drain redelivery and worker recovery on a real three-node cluster.

## 0.3.3

- Report subject permission errors as events and close only the affected subscriptions.
- Check buffered publishes against the replacement server's payload and header capabilities before replay. Negotiate header-dependent CONNECT options with each server.
- Apply the flush deadline to lock acquisition, writes and the PONG wait. Recover the connection before using a new PING after a timeout.
- Exercise these paths with restricted NATS accounts, a lower-capacity failover target and a delayed PONG.

## 0.3.2

- Add a real three-node cluster acceptance suite with 50,000 cross-node Core messages and 12,000 replicated tasks across two load phases.
- Verify seed-only discovery, subscription recovery, task redelivery after a stream leader crash, and durable progress through a consumer leader restart.
- Check all three local replica stores and durable acknowledgement progress using the official Python client and server monitoring.

## 0.3.1

- Resume durable workers after transient fetch failures and optionally extend the acknowledgement deadline during a handler.
- Add a TLS-only endpoint policy for initial connections, failover and discovery.
- Exclude expired bucket values from KV cache reads and recognize server expiration markers.
- Verify Core and JetStream examples from a packaged dependency in a fresh MoonBit module.

## 0.3.0

- Add scoped bounded JetStream publishers, continuous concurrent workers, typed configs and full pagination.
- Add Push heartbeat/flow-control handling and ordered replay with consumer-loss/reconnect recovery.
- Add standard microservice endpoints, queue groups, discovery, errors, statistics and graceful stopping.
- Add KV configuration snapshots and resynchronization; Object Store metadata watches, links and sealing.
- Add reconnect jitter, Lame Duck events, opt-in bounded unsent-message buffering and Prometheus metrics.
- Add standard .creds parsing, connection-time credential refresh and native TLS-first.
- Add independent micro/object-link interop, fragmentation/Lame Duck injection, persistent restart tests and benchmarks.

## 0.2.0

- Complete headers, connection negotiation and exact JetStream metadata parsing.
- Add scoped async TCP/TLS and browser-standard WebSocket clients.
- Add request/reply, queue groups, reconnect, cancellation cleanup, backpressure and drain.
- Add NKey and JWT nonce signing helpers, typed codecs and diagnostics CLI.
- Add JetStream management/pull consumption, KV and SHA-256-verified Object Store.
- Add independent-client interoperability, authentication, server restart and browser examples.

## 0.1.0

- Initial incremental protocol core, boundary tests and offline example.
