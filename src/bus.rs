//! The shared **bus**: topic-routed pub/sub for a coordinating team, the
//! "what just happened, and does anyone need to act?" half of the coordination
//! layer, the active complement to the [`crate::board`]'s durable "what is
//! currently true".
//!
//! A team of agent panes that only shares a board must *poll* it: state without
//! notification. The bus fixes that: a teammate **publishes a structured event**
//! to a **topic**, and other teammates **pull** the events on the topics they
//! subscribe to. Two urgency classes: [`Kind::Fyi`] (cheap, informational, lands
//! on the feed) and [`Kind::DecisionNeeded`] (an escalation: something needs a
//! lead/human decision, surfaced actively). Like the board it lives in the atrium
//! daemon (single broker process ⇒ a plain in-memory log behind the pipe, no
//! locking, no consensus).
//!
//! **Backpressure is built in from message one**, because unread messages cost
//! attention:
//! * *No echo*: you never receive your own events back ([`Bus::feed`] filters on
//!   `from`).
//! * *Pull, not push*: [`Bus::feed`] returns only events on topics the caller
//!   subscribed to (via [`Bus::subscribe`]); an agent pays only for topics it owns.
//! * *Per-agent rate cap*: [`Bus::publish`] rejects an agent that floods
//!   ([`RATE_MAX`] events per [`RATE_WINDOW_MS`]), so one looping worker can't
//!   storm the team.
//! * *Bounded ring*: at most [`RING_CAP`] events are retained; the oldest fall
//!   off. The log can never grow without bound.
//! * *Message size cap*: [`Bus::publish`] rejects an over-long payload (a single
//!   field beyond [`MAX_FIELD_CHARS`] or a whole message beyond [`MAX_MSG_CHARS`]).
//!   The bus line is a terse headline; long evidence belongs behind a
//!   `detail=<pointer>` reference (a board key, path, or URL), not inline — so
//!   the feed stays readable instead of becoming a wall of prose.
//!
//! Optionally mirrored to a snapshot file (set `ATRIUM_BUS=<path>`) so the feed and
//! subscriptions survive a restart. Pure logic + a best-effort atomic write;
//! unit-tested without a terminal.
//!
//! Paired with the [`crate::board`] (the durable source-of-truth state) as the
//! two halves of the coordination layer.

use json::{Number, Value};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};

/// Environment knob naming a snapshot file to persist the bus to. Unset ⇒ the
/// bus is in-memory only (lost on exit). Opt-in, on top of `--allow-ctl`.
pub const ENV_BUS: &str = "ATRIUM_BUS";

/// The topic that subscribes to *everything*: the lead/operator firehose.
pub const TOPIC_ALL: &str = "*";

/// How many events the ring retains before the oldest fall off (backpressure:
/// the log is bounded, never unbounded).
pub const RING_CAP: usize = 512;

/// Per-agent publish rate cap: at most this many events per [`RATE_WINDOW_MS`].
/// A worker that exceeds it is told to slow down; one looping agent can't storm
/// the team. Generous enough that normal coordination never trips it.
pub const RATE_MAX: usize = 20;
/// The sliding window (ms) the rate cap counts publishes over.
pub const RATE_WINDOW_MS: u64 = 10_000;
/// A remote session's relay budget across all its panes, per [`RATE_WINDOW_MS`].
/// The per-pane cap is keyed on a label the peer chooses, so a peer rotating
/// labels would get a fresh budget each time; this one is keyed on the origin's
/// session (the part before `/`) and holds whatever labels it uses.
pub const RELAY_SESSION_RATE_MAX: usize = 3 * RATE_MAX;
/// The most senders the rate books remember. A sender idle for a whole window
/// is forgotten first; if every one is active, the least recently active gives
/// way (its budget is then a new sender's, which a rotated name gets anyway).
pub const RATE_KEYS_CAP: usize = 1024;

/// Per-field value length cap (chars). A single field value longer than this is
/// rejected: no one field (typically a prose `msg=`) may become a wall of text.
/// Long evidence belongs behind a `detail=<pointer>` reference, not inline.
pub const MAX_FIELD_CHARS: usize = 512;
/// Whole-message size cap (chars): the sum of all field values. Keeps the bus
/// line a terse headline; anything larger should be a pointer, not a payload.
pub const MAX_MSG_CHARS: usize = 1024;

/// The urgency class of an event: the visibility-vs-approval split.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// Cheap, informational. Lands on the feed; a teammate reads it when they
    /// pull their topics. The default: most coordination is FYI.
    Fyi,
    /// An escalation: something needs a lead/human decision. Surfaced actively
    /// (counted for the bar/panel) and stays "open" until [`Bus::resolve`]d.
    DecisionNeeded,
}

impl Kind {
    /// The canonical wire/label form.
    pub fn as_str(self) -> &'static str {
        match self {
            Kind::Fyi => "fyi",
            Kind::DecisionNeeded => "decision_needed",
        }
    }

    /// Parse a kind keyword (with a couple of intuitive aliases). `None` for
    /// anything else; the caller reports a clear error.
    pub fn from_keyword(k: &str) -> Option<Kind> {
        match k {
            "fyi" | "info" | "note" => Some(Kind::Fyi),
            "decision_needed" | "decision" | "ask" | "escalate" => Some(Kind::DecisionNeeded),
            _ => None,
        }
    }
}

/// One published event: a structured message on a topic, from someone, at a time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    /// Monotonic id (the feed cursor: `feed --since <seq>` resumes after it).
    pub seq: u64,
    pub topic: String,
    pub kind: Kind,
    /// The role/pane that published it (accountability + the no-echo key).
    pub from: Option<String>,
    pub ts_ms: u64,
    /// Freeform structured payload (`BTreeMap` ⇒ stable field order).
    pub fields: BTreeMap<String, String>,
    /// A `DecisionNeeded` event that has been answered. FYI events are never
    /// "open", so this stays false for them.
    pub resolved: bool,
    /// When it was resolved (ms), if it was: what a bridge's resolution cursor
    /// reads ([`Bus::resolutions_since`]). `None` for events resolved before this
    /// field existed, which a cursor therefore never reports.
    pub resolved_at: Option<u64>,
    /// Who resolved it, when known (a pane label, `operator:<name>`, or `None`
    /// for atrium itself or an older caller of [`Bus::resolve`]).
    pub resolved_by: Option<String>,
    /// Set only on an event relayed in from another session by a bridge:
    /// `<session>/<pane label>` where it was first published. `None` means the
    /// event was published in this session. Only [`Bus::publish_relayed`] sets it.
    pub origin: Option<String>,
    /// How many bridges the event crossed to get here: 0 for a local event.
    pub hop: u8,
}

/// Where a relayed event came from: what a bridge passes to
/// [`Bus::publish_relayed`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Relay<'a> {
    /// `<session>/<pane label>` where the event was first published.
    pub origin: &'a str,
    /// Bridges crossed to get here: at least 1.
    pub hop: u8,
}

/// The shared bus: a bounded event ring plus per-subscriber topic interests.
#[derive(Debug, Default)]
pub struct Bus {
    events: VecDeque<Event>,
    next_seq: u64,
    /// subscriber → the set of topics it pulls (may include [`TOPIC_ALL`]).
    subs: BTreeMap<String, BTreeSet<String>>,
    /// subscriber → recent publish timestamps, for the rolling rate cap.
    rate: RateBook,
    /// remote session → recent relay timestamps ([`RELAY_SESSION_RATE_MAX`]).
    relay_rate: RateBook,
    path: Option<PathBuf>,
    /// When `Some`, the fleet **declared** a canonical topic vocabulary (fleet
    /// config `"topics": [...]`): publish/subscribe to a topic outside this set is
    /// rejected — strict mode, agents route only where declared. When `None`,
    /// topics are **soft-gated**: a never-before-seen topic must be created
    /// deliberately with `--new`, and a typo is met with a near-match suggestion.
    /// Two distinct paths, no bleed: `--new` never overrides a declared set.
    /// Entries are [`normalize_topic`]d.
    canonical: Option<BTreeSet<String>>,
    /// Deferred persistence ([`Bus::with_file_deferred`]): a mutation marks the
    /// bus dirty instead of rewriting the whole file, and the host takes the write
    /// with [`Bus::take_pending_write`] on its own schedule.
    deferred: bool,
    /// A deferred bus has changes not yet handed out for writing.
    dirty: bool,
}

impl Bus {
    /// An in-memory bus (no persistence).
    pub fn new() -> Self {
        Self::default()
    }

    /// A bus backed by a snapshot file, loading any existing state. A missing,
    /// empty, or corrupt file simply starts empty; persistence is best-effort
    /// and never fatal.
    pub fn with_file(path: PathBuf) -> Self {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
        let mut bus = std::fs::read_to_string(&path)
            .ok()
            .and_then(|s| parse_snapshot(&s, now_ms))
            .unwrap_or_default();
        bus.path = Some(path);
        bus
    }

    /// A bus backed by a snapshot file whose writes are **deferred**: loads like
    /// [`Bus::with_file`], but a publish, subscribe, unsubscribe or resolve only
    /// marks the bus dirty. The host collects the serialized state with
    /// [`Bus::take_pending_write`] and writes it when it chooses.
    ///
    /// For a host with a latency-sensitive loop. [`Bus::with_file`] rewrites the
    /// whole state on every mutation — a full 512-event ring is ~0.5 MB, several
    /// milliseconds per write, on whatever thread mutated the bus.
    pub fn with_file_deferred(path: PathBuf) -> Self {
        let mut bus = Self::with_file(path);
        bus.deferred = true;
        bus
    }

    /// For a deferred bus with unwritten changes: its file path and the serialized
    /// state to write there, clearing the dirty mark. `None` when nothing changed
    /// since the last call, or the bus is not deferred and file-backed. The caller
    /// owns the write; if it fails, the next mutation marks the bus dirty again.
    pub fn take_pending_write(&mut self) -> Option<(PathBuf, String)> {
        if !(self.deferred && self.dirty) {
            return None;
        }
        let path = self.path.clone()?;
        self.dirty = false;
        Some((path, snapshot(self)))
    }

    /// Declare a canonical topic vocabulary (fleet config `"topics": [...]`),
    /// switching the bus to **strict** admission: publish/subscribe outside this
    /// set is rejected. Names are [`normalize_topic`]d and `*` (the firehose) is
    /// never a declarable topic. An empty list is treated as **no declaration**
    /// (stays soft-gated) rather than "nothing is allowed" — a fleet that means
    /// to lock down declares real topics.
    pub fn set_canonical(&mut self, topics: &[String]) {
        let set: BTreeSet<String> = topics
            .iter()
            .map(|t| normalize_topic(t))
            .filter(|t| !t.is_empty() && t != TOPIC_ALL)
            .collect();
        self.canonical = if set.is_empty() { None } else { Some(set) };
    }

    /// Whether this bus enforces a declared (strict) topic vocabulary.
    pub fn is_strict(&self) -> bool {
        self.canonical.is_some()
    }

    /// Gate a publish/subscribe to `topic` under the topic policy (finding #1,
    /// fragmentation half). `create` is the caller's `--new` intent. Pure over the
    /// bus's current topics + declared set, so it unit-tests without a terminal:
    /// * **Strict** (a vocabulary was [`set_canonical`](Bus::set_canonical)d):
    ///   only a declared topic is admitted; `create` is ignored (no `--new`
    ///   escape). The error lists the allowed set.
    /// * **Soft-gated** (no declaration): an existing topic is admitted; a novel
    ///   one needs `create`, else the error offers near-matches so a typo like
    ///   `review-gate` is steered back to `review` instead of forking the feed.
    ///
    /// `*` (the firehose) is always admitted. Subscribers pass `create = true` so a
    /// soft-gate never blocks *listening* for a topic that doesn't exist yet — only
    /// publishing into the void needs the deliberate `--new`.
    pub fn admit_topic(&self, topic: &str, create: bool) -> Result<(), String> {
        let t = normalize_topic(topic);
        if t == TOPIC_ALL {
            return Ok(());
        }
        match &self.canonical {
            Some(allowed) => {
                if allowed.contains(&t) {
                    Ok(())
                } else {
                    let list = allowed.iter().cloned().collect::<Vec<_>>().join(", ");
                    Err(format!(
                        "topic {t:?} is not one of this fleet's declared topics \
                         [{list}] — coordinate on a declared topic (a declared \
                         vocabulary has no --new escape)"
                    ))
                }
            }
            None => {
                if create || self.existing_topics().contains(&t) {
                    Ok(())
                } else {
                    let hint = match near_matches(&t, &self.existing_topics()) {
                        m if !m.is_empty() => format!(" — did you mean: {}?", m.join(", ")),
                        _ => String::new(),
                    };
                    Err(format!(
                        "topic {t:?} is new and has no subscribers{hint} \
                         (use --new to create it deliberately)"
                    ))
                }
            }
        }
    }

    /// The set of topics the bus currently knows: every topic anyone subscribes to
    /// (minus `*`) unioned with every topic a retained event was published to. The
    /// same universe [`topics_with_counts`](Bus::topics_with_counts) reports, as a
    /// set for admission checks.
    fn existing_topics(&self) -> BTreeSet<String> {
        let mut names = BTreeSet::new();
        for set in self.subs.values() {
            for t in set {
                if t != TOPIC_ALL {
                    names.insert(t.clone());
                }
            }
        }
        for e in &self.events {
            names.insert(e.topic.clone());
        }
        names
    }

    /// Publish a structured event to `topic`. Enforces the per-agent rate cap
    /// (keyed on `from`; an operator with no `from` is uncapped) and the ring
    /// bound. Returns the stored event, or an error if the sender is over its
    /// rate cap. Persists if backed by a file.
    pub fn publish(
        &mut self,
        topic: &str,
        kind: Kind,
        from: Option<&str>,
        fields: &[(String, String)],
        now_ms: u64,
    ) -> Result<Event, String> {
        self.publish_inner(topic, kind, from, fields, None, now_ms)
    }

    /// Publish an event relayed in from another session: as [`publish`](Bus::publish),
    /// plus where it came from (`origin`, `<session>/<pane label>`) and how many
    /// bridges it crossed (`hop`, at least 1). The rate cap is keyed on `from`, so a
    /// bridge that passes `from = "remote:<origin>"` gives each remote pane its own
    /// budget instead of one shared by all remote traffic; and the origin's session
    /// has one budget across all its panes ([`RELAY_SESSION_RATE_MAX`]), so a peer
    /// cannot rotate labels for a fresh budget each. The caller validates
    /// `origin`; this only refuses an empty one and `hop == 0`.
    pub fn publish_relayed(
        &mut self,
        topic: &str,
        kind: Kind,
        from: Option<&str>,
        fields: &[(String, String)],
        relay: Relay<'_>,
        now_ms: u64,
    ) -> Result<Event, String> {
        if relay.origin.is_empty() {
            return Err("a relayed event needs its origin".to_string());
        }
        if relay.hop == 0 {
            return Err("a relayed event has crossed at least one bridge (hop >= 1)".to_string());
        }
        self.publish_inner(topic, kind, from, fields, Some(relay), now_ms)
    }

    fn publish_inner(
        &mut self,
        topic: &str,
        kind: Kind,
        from: Option<&str>,
        fields: &[(String, String)],
        relayed: Option<Relay<'_>>,
        now_ms: u64,
    ) -> Result<Event, String> {
        // Size cap first (before the rate/ring bookkeeping): an over-long payload
        // is a client bug the sender must fix, so it should consume neither a rate
        // slot nor a seq — same "rejected publish costs nothing" rule as the rate
        // cap. Applies to everyone, operator included: readability is not a
        // function of who posted.
        check_size(fields)?;
        // Both budgets are checked before either is spent: a refused publish
        // costs no slot in either.
        if let Some(who) = from {
            if !self.rate.has_room(who, now_ms, RATE_MAX) {
                return Err(format!(
                    "rate cap: {who:?} published more than {RATE_MAX} events in \
                     {}s; slow down (backpressure)",
                    RATE_WINDOW_MS / 1000
                ));
            }
        }
        let session = relayed.map(|r| relay_session(r.origin));
        if let Some(s) = session {
            if !self.relay_rate.has_room(s, now_ms, RELAY_SESSION_RATE_MAX) {
                return Err(format!(
                    "rate cap: remote session {s:?} relayed more than \
                     {RELAY_SESSION_RATE_MAX} events in {}s; slow down (backpressure)",
                    RATE_WINDOW_MS / 1000
                ));
            }
        }
        if let Some(who) = from {
            self.rate.record(who, now_ms);
        }
        if let Some(s) = session {
            self.relay_rate.record(s, now_ms);
        }
        // Seqs are 1-based so the initial feed cursor `--since 0` fetches the
        // very first event (the filter is `seq > since`, exclusive).
        self.next_seq += 1;
        let seq = self.next_seq;
        let event = Event {
            seq,
            topic: normalize_topic(topic),
            kind,
            from: from.map(str::to_string),
            ts_ms: now_ms,
            fields: fields.iter().cloned().collect(),
            resolved: false,
            resolved_at: None,
            resolved_by: None,
            origin: relayed.map(|r| r.origin.to_string()),
            hop: relayed.map_or(0, |r| r.hop),
        };
        self.events.push_back(event.clone());
        while self.events.len() > RING_CAP {
            self.events.pop_front();
        }
        self.persist();
        Ok(event)
    }

    /// Record `who`'s interest in `topics` (merged with any existing). Subscribe
    /// to [`TOPIC_ALL`] (`*`) to pull every topic: the lead/operator firehose.
    /// Persists if backed by a file.
    pub fn subscribe(&mut self, who: &str, topics: &[String]) {
        let set = self.subs.entry(who.to_string()).or_default();
        for t in topics {
            set.insert(normalize_topic(t));
        }
        self.persist();
    }

    /// Drop `who`'s interest in `topics`; if `topics` is empty, drop *all* of
    /// `who`'s subscriptions. Persists if backed by a file.
    pub fn unsubscribe(&mut self, who: &str, topics: &[String]) {
        if topics.is_empty() {
            self.subs.remove(who);
        } else if let Some(set) = self.subs.get_mut(who) {
            for t in topics {
                set.remove(&normalize_topic(t));
            }
            if set.is_empty() {
                self.subs.remove(who);
            }
        }
        self.persist();
    }

    /// The topics `who` subscribes to, if any.
    pub fn subscriptions(&self, who: &str) -> Option<&BTreeSet<String>> {
        self.subs.get(who)
    }

    /// The events `who` should pull: every event with `seq > since` on a topic
    /// `who` subscribes to (or any topic if `who` subscribed to [`TOPIC_ALL`]),
    /// **excluding `who`'s own events** (no echo). Oldest-first. Pull-not-push:
    /// an agent that subscribed to nothing gets nothing.
    pub fn feed(&self, who: &str, since: u64) -> Vec<&Event> {
        let subs = match self.subs.get(who) {
            Some(s) if !s.is_empty() => s,
            _ => return Vec::new(),
        };
        let all = subs.contains(TOPIC_ALL);
        self.events
            .iter()
            .filter(|e| e.seq > since)
            .filter(|e| e.from.as_deref() != Some(who))
            .filter(|e| all || subs.contains(&e.topic))
            .collect()
    }

    /// Every unresolved [`Kind::DecisionNeeded`] event, oldest-first: the open
    /// escalations the lead/human still owes an answer. Drives the bar/panel
    /// "N decisions" attention marker; unlike [`feed`](Bus::feed) it is global
    /// (the broker sees all open decisions, not a per-topic slice).
    pub fn pending_decisions(&self) -> Vec<&Event> {
        self.events
            .iter()
            .filter(|e| e.kind == Kind::DecisionNeeded && !e.resolved)
            .collect()
    }

    /// Mark a `DecisionNeeded` event resolved (answered); `true` if it existed and
    /// was open. Persists if backed by a file.
    pub fn resolve(&mut self, seq: u64) -> bool {
        self.resolve_by(seq, None, None)
    }

    /// [`resolve`](Bus::resolve), recording who resolved it and when, so a
    /// bridge reading [`resolutions_since`](Bus::resolutions_since) can tell a
    /// resolution made here from one it relayed in itself (and not send that one
    /// back). `now_ms` of `None` leaves the event out of the resolution cursor.
    pub fn resolve_by(&mut self, seq: u64, by: Option<&str>, now_ms: Option<u64>) -> bool {
        let Some(e) = self.events.iter_mut().find(|e| e.seq == seq && !e.resolved) else {
            return false;
        };
        e.resolved = true;
        e.resolved_at = now_ms;
        e.resolved_by = by.map(str::to_string);
        self.persist();
        true
    }

    /// Decisions resolved at or after `since_ms`, oldest resolution first: the
    /// cursor a bridge uses to carry a resolution back to a decision's origin.
    /// Only resolutions that recorded a time ([`resolve_by`](Bus::resolve_by) with
    /// `Some(now)`) are reported.
    ///
    /// The cursor is **inclusive**: a second resolution can land in the same
    /// millisecond after a read, and a strict cursor would skip it. A reader
    /// keeps the seqs it has seen at its cursor's millisecond and drops them.
    pub fn resolutions_since(&self, since_ms: u64) -> Vec<&Event> {
        let mut out: Vec<&Event> = self
            .events
            .iter()
            .filter(|e| e.resolved_at.is_some_and(|t| t >= since_ms))
            .collect();
        out.sort_by_key(|e| (e.resolved_at, e.seq));
        out
    }

    /// The oldest seq still in the ring, if any. A reader whose cursor is below
    /// `oldest - 1` has lost events to the ring bound ([`RING_CAP`]).
    pub fn oldest_seq(&self) -> Option<u64> {
        self.events.front().map(|e| e.seq)
    }

    /// The most recent `n` events (any topic), oldest-first: the unfiltered tail
    /// for the panel/`feed --all` view.
    pub fn tail(&self, n: usize) -> Vec<&Event> {
        let start = self.events.len().saturating_sub(n);
        self.events.iter().skip(start).collect()
    }

    /// How many subscribers would **receive** an event published to `topic`:
    /// those subscribed to `topic` explicitly or to [`TOPIC_ALL`] (`*`, the
    /// firehose). Pass `exclude = Some(who)` to drop one subscriber from the
    /// count — the publisher — so the result matches [`feed`](Bus::feed)'s no-echo
    /// rule and answers the real question "will anyone *else* see this?". That is
    /// the number the `bus pub` path uses to warn when it is zero: a publish that
    /// reaches nobody is the silent-drop footgun this makes loud.
    pub fn subscriber_count(&self, topic: &str, exclude: Option<&str>) -> usize {
        self.subs
            .iter()
            .filter(|(who, _)| exclude != Some(who.as_str()))
            .filter(|(_, set)| set.contains(topic) || set.contains(TOPIC_ALL))
            .count()
    }

    /// The active topics with how many subscribers each has, topic-sorted, for
    /// `bus topics` discoverability. A topic is "active" if anyone subscribes to it
    /// **or** any retained event was published to it — so a topic that has been
    /// published to but that nobody follows still shows up (with `0`), which is
    /// exactly the case an operator needs to see. The count includes `*`
    /// subscribers (they receive every topic); `*` itself is never listed as a
    /// topic. Deterministic: sourced from `BTreeMap`/`BTreeSet` and the event ring.
    pub fn topics_with_counts(&self) -> Vec<(String, usize)> {
        let mut names: BTreeSet<String> = BTreeSet::new();
        for set in self.subs.values() {
            for t in set {
                if t != TOPIC_ALL {
                    names.insert(t.clone());
                }
            }
        }
        for e in &self.events {
            names.insert(e.topic.clone());
        }
        names
            .into_iter()
            .map(|t| {
                let c = self.subscriber_count(&t, None);
                (t, c)
            })
            .collect()
    }

    fn persist(&mut self) {
        if self.path.is_none() {
            return;
        }
        if self.deferred {
            self.dirty = true;
            return;
        }
        if let Some(p) = &self.path {
            let _ = write_atomic(p, &snapshot(self));
        }
    }
}

/// Canonicalize a topic name so trivial variants don't fork the feed: trim
/// surrounding whitespace and lowercase. `Review`, `review `, and `review` all
/// collapse to one topic. `*` (the firehose) is returned unchanged. Applied at
/// every storage boundary (publish/subscribe) and in [`Bus::admit_topic`], so a
/// stored topic and an admission check always compare like-for-like.
pub fn normalize_topic(t: &str) -> String {
    let t = t.trim();
    if t == TOPIC_ALL {
        return t.to_string();
    }
    t.to_lowercase()
}

/// Up to three existing topics "close" to `t`, best-first, for a soft-gate typo
/// nudge. A candidate qualifies when one name is a prefix of the other (the
/// `review` / `review-gate` divergence) or the edit distance is ≤ 2 (a plain
/// typo). Ranked by edit distance, then name for determinism.
fn near_matches(t: &str, existing: &BTreeSet<String>) -> Vec<String> {
    let mut scored: Vec<(usize, &String)> = existing
        .iter()
        .filter(|e| e.as_str() != t)
        .filter_map(|e| {
            let d = levenshtein(t, e);
            let prefix = e.starts_with(t) || t.starts_with(e.as_str());
            (prefix || d <= 2).then_some((d, e))
        })
        .collect();
    scored.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(b.1)));
    scored.into_iter().take(3).map(|(_, e)| e.clone()).collect()
}

/// Classic two-row Levenshtein edit distance (char-based). Small inputs (topic
/// names), so the allocation is negligible; kept dependency-free per org policy.
fn levenshtein(a: &str, b: &str) -> usize {
    let b: Vec<char> = b.chars().collect();
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    let mut cur = vec![0usize; b.len() + 1];
    for (i, ca) in a.chars().enumerate() {
        cur[0] = i + 1;
        for (j, &cb) in b.iter().enumerate() {
            let cost = if ca == cb { 0 } else { 1 };
            cur[j + 1] = (prev[j + 1] + 1).min(cur[j] + 1).min(prev[j] + cost);
        }
        std::mem::swap(&mut prev, &mut cur);
    }
    prev[b.len()]
}

/// Enforce the message size cap: reject a single field value beyond
/// [`MAX_FIELD_CHARS`] or a whole payload beyond [`MAX_MSG_CHARS`]. The third
/// backpressure dimension (with the rate and ring caps). Char-counted (not bytes)
/// so multi-byte text isn't penalized. On rejection the error names the offending
/// field and points at the `detail=<pointer>` convention, so the fix is obvious.
fn check_size(fields: &[(String, String)]) -> Result<(), String> {
    let mut total = 0usize;
    for (k, v) in fields {
        let n = v.chars().count();
        if n > MAX_FIELD_CHARS {
            return Err(format!(
                "field {k:?} is {n} chars (cap {MAX_FIELD_CHARS}); keep the bus \
                 line a terse headline and put the long evidence behind a pointer, \
                 e.g. detail=board:<key> or detail=<path|url>"
            ));
        }
        total += n;
    }
    if total > MAX_MSG_CHARS {
        return Err(format!(
            "message is {total} chars (cap {MAX_MSG_CHARS}); split the detail out \
             behind a detail=<pointer> and keep the bus line terse"
        ));
    }
    Ok(())
}

/// Render an event as a JSON value:
/// `{"seq":…,"topic":…,"kind":…,"from":…|null,"ts":…,"resolved":…,"fields":{…}}`.
pub fn event_to_value(e: &Event) -> Value {
    let fields: Vec<(String, Value)> = e
        .fields
        .iter()
        .map(|(f, v)| (f.clone(), Value::String(v.clone())))
        .collect();
    let mut obj = vec![
        ("seq".to_string(), Value::Number(Number::Int(e.seq as i64))),
        ("topic".to_string(), Value::String(e.topic.clone())),
        (
            "kind".to_string(),
            Value::String(e.kind.as_str().to_string()),
        ),
        (
            "from".to_string(),
            e.from.clone().map(Value::String).unwrap_or(Value::Null),
        ),
        ("ts".to_string(), Value::Number(Number::Int(e.ts_ms as i64))),
        ("resolved".to_string(), Value::Bool(e.resolved)),
        ("fields".to_string(), Value::Object(fields)),
    ];
    // Additive keys, written only when set, so a local, unresolved event keeps
    // exactly the shape it always had (on the wire and in the ATRIUM_BUS file).
    if let Some(t) = e.resolved_at {
        obj.push((
            "resolved_at".to_string(),
            Value::Number(Number::Int(t as i64)),
        ));
    }
    if let Some(by) = &e.resolved_by {
        obj.push(("resolved_by".to_string(), Value::String(by.clone())));
    }
    if let Some(o) = &e.origin {
        obj.push(("origin".to_string(), Value::String(o.clone())));
        obj.push((
            "hop".to_string(),
            Value::Number(Number::Int(i64::from(e.hop))),
        ));
    }
    Value::Object(obj)
}

/// Render a slice of events as a JSON array.
pub fn events_to_value(events: &[&Event]) -> Value {
    Value::Array(events.iter().map(|e| event_to_value(e)).collect())
}

/// Serialize the whole bus (events + subscriptions + seq cursor) to a snapshot.
fn snapshot(bus: &Bus) -> String {
    let events = bus.events.iter().map(event_to_value).collect();
    let subs = bus
        .subs
        .iter()
        .map(|(who, topics)| {
            let arr = topics.iter().cloned().map(Value::String).collect();
            (who.clone(), Value::Array(arr))
        })
        .collect();
    Value::Object(vec![
        (
            "next_seq".to_string(),
            Value::Number(Number::Int(bus.next_seq as i64)),
        ),
        ("events".to_string(), Value::Array(events)),
        ("subs".to_string(), Value::Object(subs)),
    ])
    .to_string()
}

/// Parse a snapshot back into a bus (no file attached). `None` if the text is not
/// a JSON object; individual malformed events/subs are skipped, not fatal. A
/// stored resolution time is held to `now_ms` at the latest.
fn parse_snapshot(text: &str, now_ms: u64) -> Option<Bus> {
    let v = json::parse(text).ok()?;
    let mut bus = Bus::default();
    if let Some(events) = v.get("events").and_then(Value::as_array) {
        for ev in events {
            // The caps a live publish enforces hold for a loaded file too. A
            // snapshot is a file, not a publish, and without this a hand-edited one
            // could carry any number of events of any size past both caps.
            if let Some(e) = event_from_value(ev, now_ms) {
                let fields: Vec<(String, String)> = e
                    .fields
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                if check_size(&fields).is_ok() {
                    bus.events.push_back(e);
                }
            }
        }
        while bus.events.len() > RING_CAP {
            bus.events.pop_front();
        }
    }
    // next_seq is the last-used seq (1-based, pre-incremented on publish). Honor
    // the stored cursor, but never below max(seq) so ids stay unique even if the
    // snapshot was hand-edited.
    let stored = v
        .get("next_seq")
        .and_then(Value::as_i64)
        .unwrap_or(0)
        .max(0) as u64;
    let from_events = bus.events.iter().map(|e| e.seq).max().unwrap_or(0);
    bus.next_seq = stored.max(from_events);
    if let Some(subs) = v.get("subs").and_then(Value::as_object) {
        for (who, topics) in subs {
            let set: BTreeSet<String> = topics
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|t| t.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default();
            if !set.is_empty() {
                bus.subs.insert(who.clone(), set);
            }
        }
    }
    Some(bus)
}

/// Parse one event `Value`; `None` if it lacks the required shape. Provenance
/// read from a file is held to what a live event may carry: a `resolved_at`
/// past `now_ms` is `now_ms` (a far-future one would pin a reader's cursor), and
/// an invalid `origin` or `resolved_by` is dropped while the event is kept.
fn event_from_value(ev: &Value, now_ms: u64) -> Option<Event> {
    let seq = ev.get("seq").and_then(Value::as_i64)?.max(0) as u64;
    let topic = ev.get("topic").and_then(Value::as_str)?.to_string();
    let kind = Kind::from_keyword(ev.get("kind").and_then(Value::as_str)?)?;
    let from = ev.get("from").and_then(Value::as_str).map(str::to_string);
    let ts_ms = ev.get("ts").and_then(Value::as_i64).unwrap_or(0).max(0) as u64;
    let resolved = ev.get("resolved").and_then(Value::as_bool).unwrap_or(false);
    let mut fields = BTreeMap::new();
    if let Some(fo) = ev.get("fields").and_then(Value::as_object) {
        for (f, fv) in fo {
            if let Some(val) = fv.as_str() {
                fields.insert(f.clone(), val.to_string());
            }
        }
    }
    let resolved_at = ev
        .get("resolved_at")
        .and_then(Value::as_i64)
        .map(|t| (t.max(0) as u64).min(now_ms));
    let resolved_by = ev
        .get("resolved_by")
        .and_then(Value::as_str)
        .filter(|b| plain(b, RESOLVER_MAX_CHARS))
        .map(str::to_string);
    let origin = ev
        .get("origin")
        .and_then(Value::as_str)
        .filter(|o| valid_origin(o))
        .map(str::to_string);
    // A hop only means something on a relayed event; clamp a stored value to u8.
    let hop = match origin {
        Some(_) => ev
            .get("hop")
            .and_then(Value::as_i64)
            .map_or(1, |h| h.clamp(1, i64::from(u8::MAX)) as u8),
        None => 0,
    };
    Some(Event {
        seq,
        topic,
        kind,
        from,
        ts_ms,
        fields,
        resolved,
        resolved_at,
        resolved_by,
        origin,
        hop,
    })
}

/// The longest `resolved_by` kept from a file: a pane label (a role, at most
/// 64) or `operator:<name>`.
const RESOLVER_MAX_CHARS: usize = 128;

/// The session part of a relayed event's origin (`<session>/<pane label>`): the
/// key of the per-session relay budget. An origin with no `/` is all session.
fn relay_session(origin: &str) -> &str {
    origin.split_once('/').map_or(origin, |(s, _)| s)
}

/// A relayed event's origin as a live relay must give it: `<session>/<label>`,
/// the session 1 to 48 of `a-z 0-9 -` not starting or ending with `-`, the
/// label 1 to 64 characters with no `/` and nothing [`plain`] refuses.
fn valid_origin(origin: &str) -> bool {
    let Some((session, label)) = origin.split_once('/') else {
        return false;
    };
    (1..=48).contains(&session.len())
        && session
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !session.starts_with('-')
        && !session.ends_with('-')
        && !label.contains('/')
        && plain(label, 64)
}

/// A single-line value: non-empty, at most `max` characters, and nothing that
/// can end a line, drive a terminal, or reorder or hide what a line shows
/// (controls, the Unicode line/paragraph separators, bidi embeddings, overrides
/// and isolates, zero-width characters).
fn plain(s: &str, max: usize) -> bool {
    !s.is_empty()
        && s.chars().count() <= max
        && !s.chars().any(|c| {
            c.is_control()
                || matches!(
                    c,
                    '\u{2028}'
                        | '\u{2029}'
                        | '\u{200B}'..='\u{200F}'
                        | '\u{202A}'..='\u{202E}'
                        | '\u{2060}'..='\u{2064}'
                        | '\u{2066}'..='\u{2069}'
                        | '\u{FEFF}'
                )
        })
}

/// Rolling publish windows per sender, bounded to [`RATE_KEYS_CAP`] senders.
#[derive(Debug, Default)]
struct RateBook {
    windows: BTreeMap<String, VecDeque<u64>>,
}

impl RateBook {
    /// Roll `key`'s window to `now_ms`: is there room for one more under `max`?
    /// Spends nothing ([`RateBook::record`] does), so a refusal costs no slot.
    fn has_room(&mut self, key: &str, now_ms: u64, max: usize) -> bool {
        self.windows.get_mut(key).map_or(true, |w| {
            roll(w, now_ms);
            w.len() < max
        })
    }

    /// Spend one slot of `key`'s window. A new sender with the book full first
    /// forgets every idle sender, then, if all are active, the least recently
    /// active one.
    fn record(&mut self, key: &str, now_ms: u64) {
        if !self.windows.contains_key(key) && self.windows.len() >= RATE_KEYS_CAP {
            self.windows.retain(|_, w| {
                roll(w, now_ms);
                !w.is_empty()
            });
            if self.windows.len() >= RATE_KEYS_CAP {
                let stalest = self
                    .windows
                    .iter()
                    .min_by_key(|(_, w)| w.back().copied().unwrap_or(0))
                    .map(|(k, _)| k.clone());
                if let Some(k) = stalest {
                    self.windows.remove(&k);
                }
            }
        }
        self.windows
            .entry(key.to_string())
            .or_default()
            .push_back(now_ms);
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.windows.len()
    }
}

/// Drop the timestamps that fell out of the window ending at `now_ms`.
fn roll(w: &mut VecDeque<u64>, now_ms: u64) {
    let cutoff = now_ms.saturating_sub(RATE_WINDOW_MS);
    while w.front().is_some_and(|&t| t < cutoff) {
        w.pop_front();
    }
}

/// Write `contents` to `path` atomically (temp file + rename), so a reader never
/// sees a half-written bus.
fn write_atomic(path: &Path, contents: &str) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, contents)?;
    std::fs::rename(&tmp, path)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(name: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!("abus_{name}_{}.json", std::process::id()));
        let _ = std::fs::remove_file(&p);
        p
    }

    /// A deferred bus never writes on its own: a mutation only marks it dirty,
    /// the host takes one write for any number of mutations, and taking it again
    /// with nothing new yields nothing.
    #[test]
    fn a_deferred_bus_hands_its_writes_to_the_host() {
        let path = scratch("deferred");
        let mut bus = Bus::with_file_deferred(path.clone());
        bus.subscribe("lead", &["piece".to_string()]);
        bus.publish(
            "piece",
            Kind::Fyi,
            Some("lead"),
            &[("msg".into(), "a".into())],
            1,
        )
        .unwrap();
        assert!(!path.exists(), "a deferred bus must not write on mutation");
        let (to, contents) = bus.take_pending_write().expect("mutations are pending");
        assert_eq!(to, path);
        assert!(
            bus.take_pending_write().is_none(),
            "one write covers them all"
        );
        std::fs::write(&path, contents).unwrap();
        let back = Bus::with_file(path.clone());
        assert!(back
            .subscriptions("lead")
            .is_some_and(|t| t.contains("piece")));
        assert_eq!(back.tail(10).len(), 1);
        let _ = std::fs::remove_file(&path);
    }

    /// An immediate (non-deferred) bus keeps its old behaviour and never reports
    /// a pending write.
    #[test]
    fn an_immediate_bus_still_writes_on_mutation() {
        let path = scratch("immediate");
        let mut bus = Bus::with_file(path.clone());
        bus.subscribe("lead", &["piece".to_string()]);
        assert!(path.exists());
        assert!(bus.take_pending_write().is_none());
        let _ = std::fs::remove_file(&path);
    }

    /// A loaded file is held to the same caps as a live publish: past the ring
    /// only the newest events survive, and an oversized event is dropped.
    #[test]
    fn a_loaded_snapshot_is_held_to_the_ring_and_size_caps() {
        let path = scratch("caps");
        let mut events = Vec::new();
        for seq in 1..=(RING_CAP as i64 + 10) {
            events.push(format!(
                r#"{{"seq":{seq},"topic":"t","kind":"fyi","from":"a","ts":1,"resolved":false,"fields":{{"msg":"x"}}}}"#
            ));
        }
        let huge = "y".repeat(MAX_FIELD_CHARS + 1);
        events.push(format!(
            r#"{{"seq":9999,"topic":"t","kind":"fyi","from":"a","ts":1,"resolved":false,"fields":{{"msg":"{huge}"}}}}"#
        ));
        let text = format!(
            r#"{{"next_seq":0,"events":[{}],"subs":{{}}}}"#,
            events.join(",")
        );
        std::fs::write(&path, text).unwrap();
        let bus = Bus::with_file(path.clone());
        let tail = bus.tail(RING_CAP * 2);
        assert_eq!(tail.len(), RING_CAP, "the ring cap holds on load");
        assert!(
            tail.iter().all(|e| e.seq != 9999),
            "an oversized event is dropped"
        );
        assert_eq!(
            tail.last().map(|e| e.seq),
            Some(RING_CAP as u64 + 10),
            "newest kept"
        );
        let _ = std::fs::remove_file(&path);
    }

    fn f(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn publish_assigns_monotonic_seq_and_returns_event() {
        let mut b = Bus::new();
        let e0 = b
            .publish(
                "deploy",
                Kind::Fyi,
                Some("dev_1"),
                &f(&[("msg", "merged")]),
                100,
            )
            .unwrap();
        let e1 = b
            .publish(
                "deploy",
                Kind::Fyi,
                Some("dev_2"),
                &f(&[("msg", "built")]),
                101,
            )
            .unwrap();
        assert_eq!(e0.seq, 1);
        assert_eq!(e1.seq, 2);
        assert_eq!(e0.fields.get("msg").map(String::as_str), Some("merged"));
    }

    #[test]
    fn feed_is_topic_scoped_and_never_echoes_the_caller() {
        let mut b = Bus::new();
        b.subscribe("lead", &["deploy".to_string()]);
        b.subscribe("dev_1", &["deploy".to_string()]);
        b.publish("deploy", Kind::Fyi, Some("dev_1"), &f(&[("m", "x")]), 1)
            .unwrap();
        b.publish("billing", Kind::Fyi, Some("dev_2"), &f(&[("m", "y")]), 2)
            .unwrap();
        // lead subscribes to deploy → sees dev_1's deploy event, not billing.
        let lead = b.feed("lead", 0);
        assert_eq!(lead.len(), 1);
        assert_eq!(lead[0].topic, "deploy");
        // dev_1 subscribes to deploy but authored the only deploy event → no echo.
        assert!(b.feed("dev_1", 0).is_empty(), "no echo of own events");
    }

    #[test]
    fn feed_since_cursor_resumes_after_seq() {
        let mut b = Bus::new();
        b.subscribe("lead", &[TOPIC_ALL.to_string()]);
        let e0 = b.publish("t", Kind::Fyi, Some("a"), &f(&[]), 1).unwrap();
        let e1 = b.publish("t", Kind::Fyi, Some("a"), &f(&[]), 2).unwrap();
        let after0 = b.feed("lead", e0.seq);
        assert_eq!(after0.len(), 1);
        assert_eq!(after0[0].seq, e1.seq);
    }

    #[test]
    fn star_subscription_is_the_firehose() {
        let mut b = Bus::new();
        b.subscribe("lead", &[TOPIC_ALL.to_string()]);
        b.publish("a", Kind::Fyi, Some("x"), &f(&[]), 1).unwrap();
        b.publish("b", Kind::Fyi, Some("y"), &f(&[]), 2).unwrap();
        assert_eq!(b.feed("lead", 0).len(), 2, "* pulls every topic");
    }

    #[test]
    fn no_subscription_means_no_feed() {
        let mut b = Bus::new();
        b.publish("a", Kind::Fyi, Some("x"), &f(&[]), 1).unwrap();
        assert!(
            b.feed("nobody", 0).is_empty(),
            "pull-not-push: unsubscribed sees nothing"
        );
    }

    #[test]
    fn rate_cap_rejects_a_flooding_agent_then_recovers() {
        let mut b = Bus::new();
        // Fill the window right up to the cap.
        for i in 0..RATE_MAX {
            b.publish("t", Kind::Fyi, Some("loud"), &f(&[]), 1000 + i as u64)
                .unwrap();
        }
        // One more inside the window is rejected…
        let over = b.publish(
            "t",
            Kind::Fyi,
            Some("loud"),
            &f(&[]),
            1000 + RATE_MAX as u64,
        );
        assert!(over.is_err(), "over-cap publish is rejected");
        // …and a rejected publish does not consume a slot or a seq.
        assert_eq!(b.tail(RATE_MAX + 1).len(), RATE_MAX);
        // Past the window, it publishes again.
        let ok = b.publish(
            "t",
            Kind::Fyi,
            Some("loud"),
            &f(&[]),
            1000 + RATE_WINDOW_MS + 1,
        );
        assert!(ok.is_ok(), "after the window the agent recovers");
    }

    #[test]
    fn size_cap_rejects_an_over_long_field_and_points_at_detail() {
        let mut b = Bus::new();
        let huge = "x".repeat(MAX_FIELD_CHARS + 1);
        let err = b
            .publish("review", Kind::Fyi, Some("rev"), &f(&[("msg", &huge)]), 1)
            .unwrap_err();
        assert!(err.contains("msg"), "names the offending field: {err}");
        assert!(
            err.contains("detail="),
            "points at the pointer convention: {err}"
        );
        // A rejected publish consumes neither a seq nor a ring slot.
        assert!(b.tail(10).is_empty(), "over-long publish is not stored");
    }

    #[test]
    fn size_cap_rejects_on_total_even_when_each_field_fits() {
        let mut b = Bus::new();
        // Each field is within MAX_FIELD_CHARS, but together they blow MAX_MSG_CHARS.
        let big = "y".repeat(MAX_FIELD_CHARS);
        let err = b
            .publish(
                "review",
                Kind::Fyi,
                Some("rev"),
                &f(&[("a", &big), ("b", &big), ("c", &big)]),
                1,
            )
            .unwrap_err();
        assert!(err.contains("cap"), "reports the whole-message cap: {err}");
        assert!(b.tail(10).is_empty(), "over-long publish is not stored");
    }

    #[test]
    fn a_terse_headline_with_a_detail_pointer_publishes() {
        let mut b = Bus::new();
        let e = b
            .publish(
                "review",
                Kind::Fyi,
                Some("rev"),
                &f(&[
                    ("msg", "gate failed: 3 issues"),
                    ("detail", "board:review-findings"),
                ]),
                1,
            )
            .unwrap();
        assert_eq!(e.seq, 1, "a within-cap message publishes normally");
    }

    #[test]
    fn size_cap_applies_to_the_operator_too() {
        let mut b = Bus::new();
        // The operator is uncapped on RATE, but readability is not a function of
        // who posted — the size cap still applies.
        let huge = "z".repeat(MAX_FIELD_CHARS + 1);
        let err = b
            .publish("t", Kind::Fyi, None, &f(&[("msg", &huge)]), 1)
            .unwrap_err();
        assert!(err.contains("cap"), "{err}");
        assert!(b.tail(10).is_empty());
    }

    #[test]
    fn operator_without_from_is_uncapped() {
        let mut b = Bus::new();
        for i in 0..(RATE_MAX + 5) {
            b.publish("t", Kind::Fyi, None, &f(&[]), 1000 + i as u64)
                .unwrap();
        }
        // No rejection for the un-attributed operator.
        assert_eq!(b.tail(RATE_MAX + 5).len(), RATE_MAX + 5);
    }

    #[test]
    fn ring_is_bounded_dropping_oldest() {
        let mut b = Bus::new();
        for i in 0..(RING_CAP + 10) {
            // Uncapped operator publishes so the ring, not the rate cap, is under test.
            b.publish("t", Kind::Fyi, None, &f(&[("n", &i.to_string())]), i as u64)
                .unwrap();
        }
        assert_eq!(b.tail(RING_CAP + 100).len(), RING_CAP, "ring is capped");
        // The oldest fell off: with 1-based seqs 1..=RING_CAP+10, keeping the last
        // RING_CAP means the earliest retained seq is 11.
        let earliest = b.tail(RING_CAP).first().unwrap().seq;
        assert_eq!(earliest, 11);
    }

    #[test]
    fn pending_decisions_tracks_open_escalations() {
        let mut b = Bus::new();
        b.publish("t", Kind::Fyi, Some("a"), &f(&[]), 1).unwrap();
        let d = b
            .publish(
                "t",
                Kind::DecisionNeeded,
                Some("a"),
                &f(&[("q", "ship?")]),
                2,
            )
            .unwrap();
        assert_eq!(b.pending_decisions().len(), 1, "one open decision");
        assert!(b.resolve(d.seq), "resolve an open decision");
        assert!(b.pending_decisions().is_empty(), "resolved decision clears");
        assert!(!b.resolve(d.seq), "resolving twice is a no-op");
    }

    #[test]
    fn unsubscribe_removes_interest() {
        let mut b = Bus::new();
        b.subscribe("dev", &["a".to_string(), "b".to_string()]);
        b.unsubscribe("dev", &["a".to_string()]);
        let subs = b.subscriptions("dev").unwrap();
        assert!(!subs.contains("a") && subs.contains("b"));
        // Empty topics drops all.
        b.unsubscribe("dev", &[]);
        assert!(b.subscriptions("dev").is_none());
    }

    #[test]
    fn snapshot_round_trips_events_subs_and_cursor() {
        let mut b = Bus::new();
        b.subscribe("lead", &[TOPIC_ALL.to_string()]);
        b.publish(
            "deploy",
            Kind::Fyi,
            Some("dev_1"),
            &f(&[("m", "merged")]),
            10,
        )
        .unwrap();
        b.publish(
            "deploy",
            Kind::DecisionNeeded,
            Some("dev_1"),
            &f(&[("q", "ship?")]),
            11,
        )
        .unwrap();
        let snap = snapshot(&b);
        let restored = parse_snapshot(&snap, u64::MAX).unwrap();
        assert_eq!(restored.tail(10).len(), 2);
        assert_eq!(
            restored.next_seq, 2,
            "cursor survives so new ids don't collide"
        );
        assert_eq!(restored.pending_decisions().len(), 1);
        // Subscriptions survive, so the feed still resolves.
        let lead = restored.feed("lead", 0);
        assert_eq!(lead.len(), 2);
    }

    #[test]
    fn subscriber_count_counts_topic_and_star_subscribers() {
        let mut b = Bus::new();
        b.subscribe("lead", &[TOPIC_ALL.to_string()]);
        b.subscribe("dev_1", &["deploy".to_string()]);
        b.subscribe("dev_2", &["billing".to_string()]);
        // deploy: dev_1 (explicit) + lead (*) = 2; billing: dev_2 + lead = 2.
        assert_eq!(b.subscriber_count("deploy", None), 2);
        assert_eq!(b.subscriber_count("billing", None), 2);
        // a topic nobody follows explicitly still has the firehose listener.
        assert_eq!(b.subscriber_count("ghost", None), 1);
    }

    #[test]
    fn subscriber_count_excludes_the_publisher_for_no_echo_parity() {
        let mut b = Bus::new();
        b.subscribe("dev_1", &["deploy".to_string()]);
        // Only the publisher subscribes → nobody else receives it → 0.
        assert_eq!(b.subscriber_count("deploy", Some("dev_1")), 0);
        // A second subscriber makes it deliverable to one other.
        b.subscribe("dev_2", &["deploy".to_string()]);
        assert_eq!(b.subscriber_count("deploy", Some("dev_1")), 1);
    }

    #[test]
    fn topics_with_counts_unions_subscribed_and_published_topics() {
        let mut b = Bus::new();
        b.subscribe("lead", &[TOPIC_ALL.to_string()]);
        b.subscribe("dev_1", &["deploy".to_string()]);
        // published-but-unsubscribed topic must still surface (with the * count).
        b.publish("ghost", Kind::Fyi, Some("dev_2"), &f(&[]), 1)
            .unwrap();
        let topics = b.topics_with_counts();
        // '*' is not itself a topic; deploy + ghost are, both include the firehose.
        assert_eq!(
            topics,
            vec![("deploy".to_string(), 2), ("ghost".to_string(), 1)]
        );
    }

    #[test]
    fn topics_with_counts_is_empty_on_a_fresh_bus() {
        let b = Bus::new();
        assert!(b.topics_with_counts().is_empty());
    }

    #[test]
    fn normalize_topic_collapses_case_and_whitespace_but_keeps_star() {
        assert_eq!(normalize_topic("  Review "), "review");
        assert_eq!(normalize_topic("DEPLOY"), "deploy");
        assert_eq!(normalize_topic("*"), "*");
    }

    #[test]
    fn publish_and_subscribe_normalize_so_a_case_variant_still_delivers() {
        let mut b = Bus::new();
        b.subscribe("lead", &["Review".to_string()]);
        b.publish("REVIEW", Kind::Fyi, Some("rev"), &f(&[("m", "x")]), 1)
            .unwrap();
        // Subscriber followed "Review", publisher fired "REVIEW" — both normalize
        // to "review", so the feed still connects them.
        assert_eq!(b.feed("lead", 0).len(), 1, "case variants unify");
    }

    #[test]
    fn soft_gate_rejects_a_novel_topic_without_new_and_suggests_a_near_match() {
        let mut b = Bus::new();
        // Establish "review" as an existing topic.
        b.publish("review", Kind::Fyi, Some("a"), &f(&[("m", "x")]), 1)
            .unwrap();
        // A divergent typo without --new is rejected, and steered back to "review".
        let err = b.admit_topic("review-gate", false).unwrap_err();
        assert!(err.contains("--new"), "offers the deliberate escape: {err}");
        assert!(err.contains("review"), "suggests the near-match: {err}");
        // With --new the deliberate creation is admitted.
        assert!(b.admit_topic("review-gate", true).is_ok());
        // An already-existing topic needs no --new.
        assert!(b.admit_topic("review", false).is_ok());
    }

    #[test]
    fn soft_gate_always_admits_the_firehose() {
        let b = Bus::new();
        assert!(
            b.admit_topic("*", false).is_ok(),
            "* is always subscribable"
        );
    }

    #[test]
    fn strict_mode_admits_only_declared_topics_and_ignores_new() {
        let mut b = Bus::new();
        b.set_canonical(&["build".to_string(), "review".to_string()]);
        assert!(b.is_strict());
        assert!(
            b.admit_topic("Build", false).is_ok(),
            "declared, case-folded"
        );
        // Off-list is rejected even WITH --new (no escape from a declared set).
        let err = b.admit_topic("adhoc", true).unwrap_err();
        assert!(err.contains("declared"), "explains strict mode: {err}");
        assert!(
            err.contains("build") && err.contains("review"),
            "lists set: {err}"
        );
    }

    #[test]
    fn set_canonical_empty_stays_soft_gated() {
        let mut b = Bus::new();
        b.set_canonical(&[]);
        assert!(
            !b.is_strict(),
            "an empty declaration does not lock the fleet out"
        );
        // Soft-gate semantics still hold: --new creates.
        assert!(b.admit_topic("anything", true).is_ok());
    }
    // ---- relayed events and resolution cursor (W4 bridge) ------------------------

    fn msg(v: &str) -> Vec<(String, String)> {
        vec![("msg".to_string(), v.to_string())]
    }

    /// A local event keeps exactly the wire shape it always had: none of the
    /// relay or resolution keys appear until they are set.
    #[test]
    fn a_local_event_has_no_relay_or_resolution_keys() {
        let mut b = Bus::new();
        let e = b.publish("t", Kind::Fyi, Some("a"), &msg("x"), 1).unwrap();
        assert_eq!((e.origin.as_deref(), e.hop), (None, 0));
        let v = event_to_value(&e);
        for k in ["origin", "hop", "resolved_at", "resolved_by"] {
            assert!(
                v.get(k).is_none(),
                "{k} must not be written for a local event"
            );
        }
    }

    /// Only a relayed publish carries origin and hop, and both round-trip
    /// through the persisted snapshot.
    #[test]
    fn a_relayed_event_carries_origin_and_hop_and_survives_a_restart() {
        let path = scratch("relayed");
        {
            let mut b = Bus::with_file(path.clone());
            let e = b
                .publish_relayed(
                    "t",
                    Kind::Fyi,
                    Some("remote:build-a/dev_1"),
                    &msg("x"),
                    Relay {
                        origin: "build-a/dev_1",
                        hop: 1,
                    },
                    5,
                )
                .unwrap();
            assert_eq!((e.origin.as_deref(), e.hop), (Some("build-a/dev_1"), 1));
        }
        let b = Bus::with_file(path.clone());
        let e = b.tail(1)[0];
        assert_eq!(e.origin.as_deref(), Some("build-a/dev_1"));
        assert_eq!(e.hop, 1);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_relayed_publish_refuses_an_empty_origin_or_hop_zero() {
        let mut b = Bus::new();
        assert!(b
            .publish_relayed(
                "t",
                Kind::Fyi,
                None,
                &msg("x"),
                Relay { origin: "", hop: 1 },
                1
            )
            .is_err());
        assert!(b
            .publish_relayed(
                "t",
                Kind::Fyi,
                None,
                &msg("x"),
                Relay {
                    origin: "s/p",
                    hop: 0
                },
                1
            )
            .is_err());
        assert!(b.tail(10).is_empty(), "a refused relay costs no seq");
    }

    /// Each remote pane has its own rate budget when the bridge keys `from` on
    /// the origin: one chatty remote pane cannot starve another.
    #[test]
    fn relayed_events_are_rate_capped_per_remote_pane() {
        let mut b = Bus::new();
        for i in 0..RATE_MAX as u64 {
            b.publish_relayed(
                "t",
                Kind::Fyi,
                Some("remote:a/p1"),
                &msg("x"),
                Relay {
                    origin: "a/p1",
                    hop: 1,
                },
                i,
            )
            .unwrap();
        }
        assert!(b
            .publish_relayed(
                "t",
                Kind::Fyi,
                Some("remote:a/p1"),
                &msg("x"),
                Relay {
                    origin: "a/p1",
                    hop: 1
                },
                30
            )
            .is_err());
        assert!(b
            .publish_relayed(
                "t",
                Kind::Fyi,
                Some("remote:a/p2"),
                &msg("x"),
                Relay {
                    origin: "a/p2",
                    hop: 1
                },
                30
            )
            .is_ok());
    }

    /// The resolution cursor reports only timed resolutions after the cursor,
    /// in resolution order, with who resolved; the old `resolve` stays as it was.
    #[test]
    fn resolutions_since_is_a_cursor_over_timed_resolutions() {
        let mut b = Bus::new();
        let d1 = b
            .publish("t", Kind::DecisionNeeded, Some("a"), &msg("1"), 1)
            .unwrap()
            .seq;
        let d2 = b
            .publish("t", Kind::DecisionNeeded, Some("a"), &msg("2"), 2)
            .unwrap()
            .seq;
        let d3 = b
            .publish("t", Kind::DecisionNeeded, Some("a"), &msg("3"), 3)
            .unwrap()
            .seq;
        assert!(b.resolve_by(d2, Some("lead"), Some(100)));
        assert!(b.resolve_by(d1, Some("operator:bridge"), Some(200)));
        assert!(b.resolve(d3), "the untimed resolve still works");
        let got: Vec<(u64, Option<&str>)> = b
            .resolutions_since(0)
            .iter()
            .map(|e| (e.seq, e.resolved_by.as_deref()))
            .collect();
        assert_eq!(got, vec![(d2, Some("lead")), (d1, Some("operator:bridge"))]);
        assert_eq!(
            b.resolutions_since(100).len(),
            2,
            "the cursor is inclusive: the reader drops what it saw at its millisecond"
        );
        assert!(
            !b.resolve_by(d2, Some("x"), Some(300)),
            "an answered decision stays answered"
        );
        assert_eq!(b.resolutions_since(200).len(), 1);
        assert_eq!(b.resolutions_since(201).len(), 0);
    }

    #[test]
    fn oldest_seq_tracks_the_ring_front() {
        let mut b = Bus::new();
        assert_eq!(b.oldest_seq(), None);
        for i in 0..(RING_CAP as u64 + 3) {
            b.publish("t", Kind::Fyi, None, &msg("x"), i).unwrap();
        }
        assert_eq!(b.oldest_seq(), Some(4), "the first three fell off the ring");
    }

    /// A snapshot written by an older abus (no new keys) loads unchanged, and a
    /// hop stored without an origin is ignored rather than trusted.
    #[test]
    fn an_old_snapshot_loads_and_a_stray_hop_is_ignored() {
        let text = r#"{"next_seq":2,"events":[
            {"seq":1,"topic":"t","kind":"fyi","from":"a","ts":1,"resolved":false,"fields":{"msg":"old"}},
            {"seq":2,"topic":"t","kind":"fyi","from":"a","ts":2,"resolved":false,"hop":5,"fields":{}}],"subs":{}}"#;
        let b = parse_snapshot(text, 1_000).expect("an old snapshot parses");
        let t = b.tail(2);
        assert_eq!((t[0].origin.as_deref(), t[0].hop), (None, 0));
        assert_eq!((t[1].origin.as_deref(), t[1].hop), (None, 0));
    }

    fn relay_from(b: &mut Bus, origin: &str, now: u64) -> Result<Event, String> {
        b.publish_relayed(
            "t",
            Kind::Fyi,
            Some(&format!("remote:{origin}")),
            &msg("x"),
            Relay { origin, hop: 1 },
            now,
        )
    }

    /// A peer that rotates its pane labels gets a fresh per-pane budget each
    /// time, so a remote session also has one budget across all its panes;
    /// another session is not touched by it.
    #[test]
    fn relayed_events_are_rate_capped_per_remote_session() {
        let mut b = Bus::new();
        for i in 0..RELAY_SESSION_RATE_MAX {
            relay_from(&mut b, &format!("a/p{i}"), 10).unwrap();
        }
        let err = relay_from(&mut b, "a/fresh-label", 10).unwrap_err();
        assert!(err.contains("rate cap") && err.contains("\"a\""), "{err}");
        relay_from(&mut b, "b/p0", 10).expect("another session has its own budget");
        relay_from(&mut b, "a/fresh-label", 10 + RATE_WINDOW_MS + 1)
            .expect("the session's window rolls like a pane's");
    }

    /// A refused relay costs neither budget: a pane over its own cap does not
    /// spend its session's.
    #[test]
    fn a_refused_relay_costs_no_rate_slot() {
        let mut b = Bus::new();
        for _ in 0..RATE_MAX {
            relay_from(&mut b, "a/p1", 10).unwrap();
        }
        for _ in 0..5 {
            assert!(relay_from(&mut b, "a/p1", 10).is_err());
        }
        for i in 0..(RELAY_SESSION_RATE_MAX - RATE_MAX) {
            relay_from(&mut b, &format!("a/q{i}"), 10).unwrap();
        }
        assert!(relay_from(&mut b, "a/q-last", 10).is_err());
    }

    /// Every sender ever seen used to keep a rate entry forever; the books now
    /// hold at most `RATE_KEYS_CAP` senders, idle ones first out.
    #[test]
    fn the_rate_books_stay_bounded() {
        let mut b = Bus::new();
        for i in 0..(RATE_KEYS_CAP as u64 + 50) {
            b.publish("t", Kind::Fyi, Some(&format!("w{i}")), &msg("x"), i * 20)
                .unwrap();
        }
        assert!(b.rate.len() <= RATE_KEYS_CAP, "{}", b.rate.len());
        for i in 0..(RATE_KEYS_CAP as u64 + 50) {
            relay_from(&mut b, &format!("s{i}/p"), 50_000 + i * 20).unwrap();
        }
        assert!(
            b.relay_rate.len() <= RATE_KEYS_CAP,
            "{}",
            b.relay_rate.len()
        );
        // All active at once: the least recently active sender gives way (its
        // budget is then a new sender's, which rotating a name gets anyway).
        let mut b = Bus::new();
        for i in 0..(RATE_KEYS_CAP + 10) {
            b.publish("t", Kind::Fyi, Some(&format!("w{i}")), &msg("x"), 5)
                .unwrap();
        }
        assert!(b.rate.len() <= RATE_KEYS_CAP);
    }

    /// Two resolutions in the same millisecond, one each side of a read: the
    /// cursor is inclusive, so the second is not lost (a reader drops the seqs
    /// it already saw at the cursor's millisecond).
    #[test]
    fn a_resolution_in_the_cursors_millisecond_is_not_lost() {
        let mut b = Bus::new();
        let d1 = b
            .publish("t", Kind::DecisionNeeded, Some("a"), &msg("1"), 1)
            .unwrap()
            .seq;
        let d2 = b
            .publish("t", Kind::DecisionNeeded, Some("a"), &msg("2"), 2)
            .unwrap()
            .seq;
        assert!(b.resolve_by(d1, Some("lead"), Some(500)));
        let first: Vec<u64> = b.resolutions_since(0).iter().map(|e| e.seq).collect();
        assert_eq!(first, vec![d1]);
        assert!(b.resolve_by(d2, Some("lead"), Some(500)));
        let next: Vec<u64> = b.resolutions_since(500).iter().map(|e| e.seq).collect();
        assert_eq!(next, vec![d1, d2]);
    }

    /// A loaded `resolved_at` in the future is held to now, so a hostile file
    /// cannot pin a reader's resolution cursor past every later answer.
    #[test]
    fn a_loaded_resolution_time_is_held_to_now() {
        let text = r#"{"next_seq":1,"events":[
            {"seq":1,"topic":"t","kind":"decision_needed","from":"a","ts":1,"resolved":true,
             "resolved_at":9000000000000000,"resolved_by":"lead","fields":{}}],"subs":{}}"#;
        let b = parse_snapshot(text, 1_000).unwrap();
        assert_eq!(b.tail(1)[0].resolved_at, Some(1_000));
    }

    /// A loaded `origin` or `resolved_by` is held to what a live one may be: an
    /// invalid value is dropped and the event kept.
    #[test]
    fn a_loaded_origin_or_resolver_is_validated() {
        let text = "{\"next_seq\":6,\"events\":[
            {\"seq\":1,\"topic\":\"t\",\"kind\":\"fyi\",\"ts\":1,\"origin\":\"build-a/dev_1\",\"hop\":2,\"fields\":{}},
            {\"seq\":2,\"topic\":\"t\",\"kind\":\"fyi\",\"ts\":1,\"origin\":\"Build A/dev\",\"hop\":2,\"fields\":{}},
            {\"seq\":3,\"topic\":\"t\",\"kind\":\"fyi\",\"ts\":1,\"origin\":\"a/b/c\",\"fields\":{}},
            {\"seq\":4,\"topic\":\"t\",\"kind\":\"fyi\",\"ts\":1,\"origin\":\"a/\\u001b[2J\",\"fields\":{}},
            {\"seq\":5,\"topic\":\"t\",\"kind\":\"decision_needed\",\"ts\":1,\"resolved\":true,
             \"resolved_at\":5,\"resolved_by\":\"lead\\u202e\",\"fields\":{}},
            {\"seq\":6,\"topic\":\"t\",\"kind\":\"decision_needed\",\"ts\":1,\"resolved\":true,
             \"resolved_at\":5,\"resolved_by\":\"operator:bridge\",\"fields\":{}}],\"subs\":{}}";
        let b = parse_snapshot(text, 1_000).unwrap();
        let t = b.tail(6);
        assert_eq!(t.len(), 6, "every event is kept");
        assert_eq!(
            (t[0].origin.as_deref(), t[0].hop),
            (Some("build-a/dev_1"), 2)
        );
        for e in &t[1..4] {
            assert_eq!((e.origin.as_deref(), e.hop), (None, 0), "seq {}", e.seq);
        }
        assert_eq!(t[4].resolved_by, None);
        assert!(t[4].resolved, "the resolution itself stands");
        assert_eq!(t[5].resolved_by.as_deref(), Some("operator:bridge"));
    }
}
