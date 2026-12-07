# Changelog

All notable changes to this project are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.3.0] - 2026-12-07

### Added
- **Relayed events: `Bus::publish_relayed` and `Relay`, with `Event::origin`
  and `Event::hop`.** A bridge between sessions publishes an event it carried in
  with where it was first published (`<session>/<pane label>`) and how many
  bridges it crossed (at least 1). Only `publish_relayed` sets them, so a plain
  `publish` cannot pass itself off as remote. The rate cap is still keyed on
  `from`, so a bridge that uses `from = "remote:<origin>"` gives each remote
  pane its own budget.
- **A per-session relay budget, `RELAY_SESSION_RATE_MAX` (60 per 10 s).** The
  per-pane cap is keyed on a label the remote peer chooses, so a peer rotating
  labels got a fresh budget with each one. A relayed event now also spends a
  budget keyed on its origin's session (the part before `/`). Both budgets are
  checked before either is spent, so a refused publish costs no slot in either.
- **The rate books are bounded, `RATE_KEYS_CAP` (1024 senders).** Every sender
  ever seen kept an entry forever. A new sender with the books full forgets the
  idle senders first, then, if every one is active, the least recently active
  one (its budget becomes a new sender's, which a rotated name gets anyway).
- **A resolution cursor: `Bus::resolve_by`, `Bus::resolutions_since`, and
  `Event::resolved_at` / `Event::resolved_by`.** `resolve` flips a flag without
  a new seq, so a reader following the feed by seq never saw an answer.
  `resolve_by(seq, by, now)` records who answered and when;
  `resolutions_since(ms)` returns the timed resolutions at or after a cursor,
  oldest first. The cursor is inclusive: two resolutions in one millisecond can
  straddle a read, and a strict cursor would lose the second. A reader drops
  the seqs it already saw at its cursor's millisecond. `resolve` is unchanged
  and records neither.
- **`Bus::oldest_seq`**, so a reader can tell its cursor fell behind the ring.

### Changed
- **`Event` has four new public fields** (`resolved_at`, `resolved_by`,
  `origin`, `hop`), so code that builds an `Event` with a struct literal must
  set them. That is why this is 0.3.0.
- **The JSON shape is additive.** `event_to_value` writes `resolved_at` and
  `resolved_by` only when set, and `origin` with `hop` only on a relayed event,
  so a local, unanswered event is byte-for-byte what it was. A snapshot written
  by 0.2 loads unchanged; a stored `hop` without an `origin` is ignored.
- **A loaded snapshot's provenance is held to what a live event may carry.** A
  `resolved_at` later than the load time is clamped to it, so a hostile file
  cannot pin a reader's resolution cursor in the future. An `origin` that is not
  `<session>/<label>` (session 1 to 48 of `a-z 0-9 -`, label 1 to 64 plain
  characters without `/`) is dropped with its `hop`, and a `resolved_by` that
  is empty, over 128 characters, or holds a control, bidi or zero-width
  character is dropped. The event itself is kept.

## [0.2.1] - 2026-09-17

### Added
- **Deferred persistence: `Bus::with_file_deferred` / `Board::with_file_deferred`
  and `take_pending_write`.** A file-backed bus or board rewrote its whole state
  on every mutation, on the mutating thread — a full 512-event ring is ~0.5 MB and
  several milliseconds per write. A deferred one only marks itself dirty; the host
  takes one serialized write covering any number of mutations and writes it where
  and when it chooses. `with_file` is unchanged.

### Fixed
- **A loaded bus snapshot is held to the ring and size caps.** The caps applied
  only to a live publish, so a hand-edited snapshot could load any number of
  events of any size. Past `RING_CAP` only the newest events are kept, and an
  event over the field or message cap is dropped.

## [0.2.0] - 2026-09-12

### Added
- **Bus discoverability:** `Bus::subscriber_count` (who would receive a topic,
  optionally excluding the publisher) and `Bus::topics_with_counts` (every known
  topic with its subscriber count). Additive.
- **Message size caps**, the third backpressure dimension beside the publish
  rate cap and the event ring: a field may hold `MAX_FIELD_CHARS` (512) and a
  whole message `MAX_MSG_CHARS` (1024). An oversized publish is refused.
- **A layered topic policy:** soft-gated by default, strict once a canonical
  vocabulary is declared with `Bus::set_canonical`. `Bus::admit_topic` applies
  the policy, so a team converges on one set of topics.

## [0.1.0] - 2026-09-01

### Added
- **Initial extraction from atrium.** The coordination layer, the shared `board`
  and the pub/sub `bus`, lifted out of atrium into its own one-concern org crate,
  unchanged in behavior and API.
  - `board`: a schemaless `key → fields` source-of-truth tracker: `set` (merge;
    empty value clears a field), `get`, `list`, `del`, `updated_by`/`updated_ms`
    accountability, and opt-in atomic snapshot persistence (`ENV_BOARD`).
  - `bus`: topic-routed pub/sub: `publish` (`fyi` vs `decision_needed`),
    `subscribe`/`unsubscribe` (with a `*` firehose), `feed` (pull by topic with a
    resumable cursor, no self-echo), `resolve`, and `pending_decisions`.
    Backpressure built in: no echo, pull-not-push, a per-agent publish rate cap,
    and a bounded event ring. Opt-in atomic snapshot persistence (`ENV_BUS`).
  - Pure logic over in-memory state; zero third-party dependencies (std + the org
    `json` crate). 16 unit tests carried over from atrium.

[Unreleased]: https://github.com/nativelite/abus/compare/v0.2.1...HEAD
[0.2.1]: https://github.com/nativelite/abus/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/nativelite/abus/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/nativelite/abus/releases/tag/v0.1.0
