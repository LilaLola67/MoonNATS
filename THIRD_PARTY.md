# Third-party sources

MoonNATS source is licensed under Apache-2.0. Protocol definitions and compatibility behavior are referenced from the following primary sources; no nats.go source has been copied or translated into this repository.

| Source | Use | License |
| --- | --- | --- |
| [NATS documentation](https://docs.nats.io/reference/protocols/client) | Client wire protocol and JetStream API behavior | Upstream documentation terms |
| [nats-io/jwt](https://github.com/nats-io/jwt) | Operator/account/user claim layout for synthetic test credentials | Apache-2.0 |
| [nats-io/nats.go](https://github.com/nats-io/nats.go) | API capability reference; KV/Object Store conventions and microservice discovery schemas | Apache-2.0 |
| [MoonBit core](https://github.com/moonbitlang/core) | Runtime, networking, TLS, JSON and encodings; linked into compiled output | Apache-2.0 plus upstream notices retained in LICENSES/moonbit-core-NOTICE.txt |
| [moonbitlang/x](https://github.com/moonbitlang/x) | SHA-256, UTC time formatting and system utilities | Apache-2.0 |
| [hustcer/mbt-ed25519](https://github.com/hustcer/mbt-ed25519) | Dependency for Ed25519 key derivation and signatures | Apache-2.0 |
| [nats-io/nats-server](https://github.com/nats-io/nats-server) | External test server, downloaded separately; not bundled | Apache-2.0 |
| [nats-io/nats.py](https://github.com/nats-io/nats.py) | External independent interoperability tests; not runtime code | Apache-2.0 |
| [python-websockets/websockets](https://github.com/python-websockets/websockets) | External test-only WebSocket transport for deterministic reply reordering; not bundled | BSD-3-Clause |

Dependencies are resolved by the MoonBit toolchain and are not vendored into this repository. Test downloads, generated certificates and server data are excluded from both Git and package archives. The all-zero signing seed in the authentication regression vector is public synthetic test data and must never be used as a deployment key.

## Retained license texts

The Mooncakes source module includes LICENSE, NOTICE, this file, and LICENSES/.
The upstream legal texts in LICENSES/ are reproduced with line endings normalized
to LF. LICENSES/manifest.json records their SHA-256 values and the pinned versions.

| Retained text | Provenance |
| --- | --- |
| moonbit-core-LICENSE.txt and moonbit-core-NOTICE.txt | Unmodified legal texts from the official core archive for 1.0.0-rc1+3c0520448, https://cli.moonbitlang.com/cores/core-1.0.0-rc1%2B3c0520448.zip |
| moonbit-toolchain-CREDITS.md | Official 1.0.0-rc1+3c0520448 toolchain CREDITS.md, including the simdutf MIT license. Optional compiler/optimizer entries describe the toolchain; these tools are not included in MoonNATS output archives. |
| hustcer-ed25519-LICENSE.txt | LICENSE from the Mooncakes hustcer/ed25519@0.6.1 archive, including the upstream copyright attribution |
| moonbitlang-x-Apache-2.0.txt and moonbitlang-x-COPYRIGHT.txt | Full Apache-2.0 text and the original copyright/license header from moonbitlang/x@0.5.7 crypto/sha256.mbt. The registry module declares Apache-2.0 but omits a root LICENSE file. |
| moonbitlang-x-bcrypt-LICENSE.txt | The upstream x@0.5.7 bcrypt license is retained in full for completeness; bcrypt is not used by MoonNATS. |

The complete core NOTICE is also reproduced in the root NOTICE. It retains the
original Go, V8, fdlibm, musl and other attributions, including notices for code
that may be unused by a particular target.

## Compiled distributions

Run `python scripts/package_distribution.py browser` or
`python scripts/package_distribution.py cli` after `moon update`, using the pinned
toolchain, Node.js and a system C compiler. Both ZIPs include all legal files.
The browser page links to NOTICE and LICENSE. Its browser.js also embeds the
complete license and notice texts in a leading `@license` comment, so copying
that file alone retains the notices. Preserve this comment when repackaging or
minifying the file, or distribute the complete legal files alongside it.

The packaging script verifies upstream core/runtime and Ed25519 texts against
the installed versions, checks dependency pins, and validates the ZIP contents
before publishing the output under _build/dist/. It refuses stale inventories.
CI removes legal files from test archives to verify that omissions are rejected,
then runs the packaged JS and CLI against a real NATS server. The source module
archive is checked independently for the same legal files.

The native archive contains the CLI for the build platform. Deployments must
provide the target platform's system libraries, including OpenSSL where required;
the archive does not bundle those libraries or the MoonBit compiler.
