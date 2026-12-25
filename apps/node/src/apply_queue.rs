//! Decides which topics the next reconcile pass takes and when, so no topic waits for another one.
// Copyright (c) 2026 The Aruna Contributors
// SPDX-License-Identifier: MIT or Apache-2.0

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::{Duration, Instant};

use aruna_ops_identity::queue_backoff::retry_delay_ms;
use irokle::TopicId;

/// Topics of a pass from which on it takes all that are ready again.
const SHARE_END: usize = 256;

/// How a pass over some topics ended.
#[derive(Debug, PartialEq)]
pub(crate) enum PassEnd {
    /// It applied what it could: `left` has more, and `failed` could not apply for now.
    Applied {
        left: Vec<TopicId>,
        failed: BTreeSet<TopicId>,
    },
    /// It applied nothing, since other commits always came first.
    Conflict,
    /// It applied nothing, as one bad topic may leave it.
    Lost,
    /// Storage does not work, which no other topic escapes.
    Broken,
}

/// What the loop that applies topics does next.
#[derive(Debug, PartialEq)]
pub(crate) enum NextPass {
    Run(Vec<TopicId>),
    /// Nothing can apply for so long, unless a trigger comes.
    Wait(Duration),
    /// Nothing is left, and the loop ends.
    Idle,
}

/// The topics with unapplied events. Work that is left runs at once; only what failed by itself
/// waits, and only for its own time.
#[derive(Debug, Default)]
pub(crate) struct ApplyQueue {
    running: bool,
    ready: VecDeque<TopicId>,
    /// Topics whose last try failed, with their tries and the time of the next one.
    failed: BTreeMap<TopicId, (u32, Instant)>,
    /// Topics a pass takes at most after a lost one. It grows back with each pass that applies.
    share: Option<usize>,
    /// Passes in a row that storage broke, and until when it is left alone.
    broken: Option<(u32, Instant)>,
    /// Since when topics wait for a pass.
    since: Option<Instant>,
    /// Whether the next pass also looks for waiting events that are ready.
    search: bool,
}

impl ApplyQueue {
    /// Takes in triggered topics; `true` when no loop runs yet and the caller starts one.
    pub(crate) fn add(&mut self, topics: Vec<TopicId>, now: Instant) -> bool {
        for topic_id in topics {
            // A failed topic takes the new events along with its next try, unless that runs now.
            let waits = self.failed.get(&topic_id).is_some_and(|(_, at)| *at > now);
            if !waits && !self.ready.contains(&topic_id) {
                self.ready.push_back(topic_id);
            }
        }
        if !self.ready.is_empty() {
            self.since.get_or_insert(now);
        }
        let starts = !self.running && !self.ready.is_empty();
        self.running |= starts;
        starts
    }

    pub(crate) fn next(&mut self, now: Instant) -> NextPass {
        if let Some((_, until)) = self.broken
            && until > now
        {
            return NextPass::Wait(until - now);
        }
        let due =
            |(topic_id, (_, at)): (&TopicId, &(u32, Instant))| (*at <= now).then_some(*topic_id);
        for topic_id in self.failed.iter().filter_map(due) {
            if !self.ready.contains(&topic_id) {
                self.ready.push_back(topic_id);
            }
        }
        if self.ready.is_empty() {
            let Some(next) = self.failed.values().map(|(_, at)| *at).min() else {
                self.running = false;
                return NextPass::Idle;
            };
            return NextPass::Wait(next - now);
        }
        self.since = None;
        let most = self.share.unwrap_or(usize::MAX).min(self.ready.len());
        NextPass::Run(self.ready.drain(..most).collect())
    }

    /// Lets the next pass also look for waiting events that are ready.
    pub(crate) fn search(&mut self) {
        self.search = true;
    }

    /// Whether the pass over `topics` looks for waiting events that are ready. One that repeats a
    /// failed topic does: what it could not release lies behind its cursor and does not come again.
    pub(crate) fn searches(&mut self, topics: &[TopicId]) -> bool {
        let repeats = (topics.iter()).any(|topic_id| self.failed.contains_key(topic_id));
        std::mem::take(&mut self.search) || repeats
    }

    /// Takes in how the pass over `topics` ended.
    pub(crate) fn finished(&mut self, topics: Vec<TopicId>, end: PassEnd, now: Instant) {
        match end {
            PassEnd::Applied { mut left, failed } => {
                self.broken = None;
                let reduced = self.share.is_some();
                self.share = (self.share.map(|share| share * 2)).filter(|share| *share < SHARE_END);
                for topic_id in topics.iter().filter(|topic_id| !failed.contains(topic_id)) {
                    self.failed.remove(topic_id);
                }
                // A topic that this pass woke may be among them. If it failed before, the time of
                // its own next try stays, or passes over others would put it off for ever.
                for topic_id in failed {
                    if topics.contains(&topic_id) || !self.failed.contains_key(&topic_id) {
                        self.fail(topic_id, now);
                    }
                }
                left.retain(|topic_id| !self.failed.contains_key(topic_id));
                // A smaller pass has left topics out, and these come before more of the same.
                match reduced {
                    true => self.put_behind(left),
                    false => self.put_back(left),
                }
            }
            // A smaller pass is faster and seldom meets another commit, and it parts a bad topic
            // from the others. Neither needs a pause.
            PassEnd::Conflict | PassEnd::Lost if topics.len() > 1 => {
                self.share = Some(topics.len() / 2);
                self.put_back(topics);
            }
            PassEnd::Conflict => self.put_behind(topics),
            PassEnd::Lost => topics
                .into_iter()
                .for_each(|topic_id| self.fail(topic_id, now)),
            PassEnd::Broken => {
                let tries = self.broken.map_or(0, |(tries, _)| tries);
                let after = Duration::from_millis(retry_delay_ms(tries));
                self.broken = Some((tries.saturating_add(1), now + after));
                self.put_back(topics);
            }
        }
    }

    /// Forgets everything, so the loop ends.
    pub(crate) fn clear(&mut self) {
        let running = self.running;
        *self = Self {
            running,
            ..Self::default()
        };
    }

    /// The topics that wait, whether a loop runs, and since when the first one waits.
    pub(crate) fn lag(&self, now: Instant) -> (usize, bool, Duration) {
        let age = self.since.map_or(Duration::ZERO, |since| now - since);
        (self.ready.len() + self.failed.len(), self.running, age)
    }

    fn fail(&mut self, topic_id: TopicId, now: Instant) {
        let tries = self.failed.get(&topic_id).map_or(0, |(tries, _)| *tries);
        let after = Duration::from_millis(retry_delay_ms(tries));
        let next = (tries.saturating_add(1), now + after);
        self.failed.insert(topic_id, next);
        self.ready.retain(|ready| *ready != topic_id);
    }

    /// Lets `topics` go first in their order, or a busy node would never reach some of them.
    fn put_back(&mut self, topics: Vec<TopicId>) {
        self.ready.retain(|ready| !topics.contains(ready));
        for topic_id in topics.into_iter().rev() {
            self.ready.push_front(topic_id);
        }
    }

    /// Lets `topics` go behind those that wait. A failed one comes back at its own time.
    fn put_behind(&mut self, topics: Vec<TopicId>) {
        self.ready.retain(|ready| !topics.contains(ready));
        let waits = |topic_id: &TopicId| !self.failed.contains_key(topic_id);
        self.ready.extend(topics.into_iter().filter(waits));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn topics(bytes: impl IntoIterator<Item = u8>) -> Vec<TopicId> {
        let topic = |byte| TopicId::from_bytes([byte; 32]);
        bytes.into_iter().map(topic).collect()
    }

    fn applied(left: Vec<TopicId>, failed: Vec<TopicId>) -> PassEnd {
        PassEnd::Applied {
            left,
            failed: failed.into_iter().collect(),
        }
    }

    // A lost conflict costs no pause, however often it happens: each next pass is smaller, and once
    // the passes apply again they grow back.
    #[test]
    fn conflicts_never_pause() {
        let (mut queue, now) = (ApplyQueue::default(), Instant::now());
        assert!(queue.add(topics(0..200), now));
        for most in [200, 100, 50, 25, 12, 6, 3, 1, 1, 1] {
            let NextPass::Run(batch) = queue.next(now) else {
                panic!("a conflict makes {most} topics wait");
            };
            assert_eq!(batch.len(), most);
            queue.finished(batch, PassEnd::Conflict, now);
        }
        let (mut seen, mut sizes) = (BTreeSet::new(), Vec::new());
        while let NextPass::Run(batch) = queue.next(now) {
            sizes.push(batch.len());
            seen.extend(batch.iter().copied());
            queue.finished(batch, applied(Vec::new(), Vec::new()), now);
        }
        assert_eq!(seen, topics(0..200).into_iter().collect());
        assert_eq!(sizes[..5], [1, 2, 4, 8, 16]);
    }

    // A pass wakes topics that waited for one it applied. One of them that fails gets its next try as
    // well, although the pass was not started with it.
    #[test]
    fn woken_topic_retries() {
        let (mut queue, now) = (ApplyQueue::default(), Instant::now());
        queue.add(topics([1]), now);
        assert_eq!(queue.next(now), NextPass::Run(topics([1])));
        queue.finished(topics([1]), applied(Vec::new(), topics([2])), now);
        let NextPass::Wait(pause) = queue.next(now) else {
            panic!("the failed topic is forgotten");
        };
        assert_eq!(queue.next(now + pause), NextPass::Run(topics([2])));
    }

    // Only a pass that repeats a failed topic looks for waiting events, and the one after somebody
    // asked for it. A topic that never applies waits longer each time and holds back no other one.
    #[test]
    fn repeated_pass_searches() {
        let (mut queue, mut now) = (ApplyQueue::default(), Instant::now());
        queue.add(topics([1]), now);
        assert_eq!(queue.next(now), NextPass::Run(topics([1])));
        assert!(!queue.searches(&topics([1])));
        for tries in 0..5 {
            queue.finished(topics([1]), applied(Vec::new(), topics([1])), now);
            let pause = Duration::from_millis(retry_delay_ms(tries));
            assert_eq!(queue.next(now), NextPass::Wait(pause));
            queue.add(topics([2]), now);
            assert_eq!(queue.next(now), NextPass::Run(topics([2])));
            assert!(!queue.searches(&topics([2])));
            queue.finished(topics([2]), applied(Vec::new(), Vec::new()), now);
            now += pause;
            assert_eq!(queue.next(now), NextPass::Run(topics([1])));
            assert!(queue.searches(&topics([1])));
        }
        queue.search();
        assert!(queue.searches(&topics([2])));
        assert!(!queue.searches(&topics([2])));
    }

    // Another writer always comes first on the rows of topic 77. All others apply meanwhile, and
    // topic 77 is tried over and over, so it applies as soon as that writer leaves a gap.
    #[test]
    fn busy_topic_alone() {
        let (mut queue, now) = (ApplyQueue::default(), Instant::now());
        let busy = topics([77])[0];
        queue.add(topics(0..200), now);
        let (mut seen, mut passes, mut alone) = (BTreeSet::new(), 0, 0);
        while seen.len() < 199 || alone < 10 {
            let NextPass::Run(batch) = queue.next(now) else {
                panic!("a topic waits after {passes} passes");
            };
            passes += 1;
            assert!(passes < 60, "only {} topics applied", seen.len());
            alone += usize::from(batch == [busy]);
            let end = match batch.contains(&busy) {
                true => PassEnd::Conflict,
                false => applied(Vec::new(), Vec::new()),
            };
            if end != PassEnd::Conflict {
                seen.extend(batch.iter().copied());
            }
            queue.finished(batch, end, now);
        }
        assert_eq!(queue.next(now), NextPass::Run(vec![busy]));
        queue.finished(vec![busy], applied(Vec::new(), Vec::new()), now);
        assert_eq!(queue.next(now), NextPass::Idle);
    }

    // A topic that fails waits for its own time, and no other topic waits with it. New events of it
    // do not try it again before, and none that come while it runs are forgotten.
    #[test]
    fn failure_waits_alone() {
        let (mut queue, now) = (ApplyQueue::default(), Instant::now());
        queue.add(topics([1, 2]), now);
        assert_eq!(queue.next(now), NextPass::Run(topics([1, 2])));
        queue.finished(topics([1, 2]), applied(Vec::new(), topics([1])), now);
        let first = Duration::from_millis(retry_delay_ms(0));
        assert_eq!(queue.next(now), NextPass::Wait(first));

        assert!(!queue.add(topics([1, 3]), now), "the loop still runs");
        assert_eq!(queue.next(now), NextPass::Run(topics([3])));
        queue.finished(topics([3]), applied(Vec::new(), Vec::new()), now);

        let due = now + first;
        assert_eq!(queue.next(due), NextPass::Run(topics([1])));
        queue.add(topics([1]), due);
        queue.finished(topics([1]), applied(Vec::new(), Vec::new()), due);
        assert_eq!(queue.next(due), NextPass::Run(topics([1])));
        queue.finished(topics([1]), applied(Vec::new(), Vec::new()), due);
        assert_eq!(queue.next(due), NextPass::Idle);
        assert!(queue.add(topics([1]), due), "a later trigger starts a loop");
    }

    // One bad topic that ends a whole pass is found by halving, and all others apply at once.
    #[test]
    fn bad_topic_parted() {
        let (mut queue, now) = (ApplyQueue::default(), Instant::now());
        let bad = topics([77])[0];
        queue.add(topics(0..100), now);
        let mut done = BTreeSet::new();
        while let NextPass::Run(batch) = queue.next(now) {
            let end = match batch.contains(&bad) {
                true => PassEnd::Lost,
                false => applied(Vec::new(), Vec::new()),
            };
            if end != PassEnd::Lost {
                done.extend(batch.iter().copied());
            }
            queue.finished(batch, end, now);
        }
        assert_eq!(done.len(), 99);
        let first = Duration::from_millis(retry_delay_ms(0));
        assert_eq!(queue.next(now), NextPass::Wait(first));
        assert_eq!(queue.next(now + first), NextPass::Run(vec![bad]));
    }

    // What a pass left goes on at once and before newer topics. Only broken storage stops them all.
    #[test]
    fn left_goes_first() {
        let (mut queue, now) = (ApplyQueue::default(), Instant::now());
        queue.add(topics([1, 2, 3]), now);
        let NextPass::Run(batch) = queue.next(now) else {
            panic!("three topics are ready");
        };
        queue.add(topics([4, 2]), now);
        queue.finished(batch, applied(topics([3, 2]), Vec::new()), now);
        assert_eq!(queue.next(now), NextPass::Run(topics([3, 2, 4])));
        queue.finished(topics([3, 2, 4]), PassEnd::Broken, now);
        let first = Duration::from_millis(retry_delay_ms(0));
        queue.add(topics([5]), now);
        assert_eq!(queue.next(now), NextPass::Wait(first));
        assert_eq!(queue.next(now + first), NextPass::Run(topics([3, 2, 4, 5])));
    }

    // One topic always has more to apply and a second one always meets another commit. The third
    // still gets its turn.
    #[test]
    fn backlog_yields() {
        let (mut queue, now) = (ApplyQueue::default(), Instant::now());
        queue.add(topics([1, 2]), now);
        assert_eq!(queue.next(now), NextPass::Run(topics([1, 2])));
        queue.finished(topics([1, 2]), PassEnd::Conflict, now);
        queue.add(topics([3]), now);
        let mut taken = Vec::new();
        for _ in 0..6 {
            let NextPass::Run(batch) = queue.next(now) else {
                panic!("ready topics stopped");
            };
            let end = match batch.contains(&topics([2])[0]) {
                true => PassEnd::Conflict,
                false => applied(topics([1]), Vec::new()),
            };
            taken.extend(batch.clone());
            queue.finished(batch, end, now);
        }
        assert!(taken.contains(&topics([3])[0]), "{taken:?}");
    }

    // The same two, and a failed topic whose next try is due. It must not end up in every lost pass.
    #[test]
    fn due_try_applies() {
        let (mut queue, now) = (ApplyQueue::default(), Instant::now());
        let [busy, conflicted, due] = [1, 2, 3].map(|byte| topics([byte])[0]);
        queue.add(vec![due], now);
        assert_eq!(queue.next(now), NextPass::Run(vec![due]));
        queue.finished(vec![due], PassEnd::Lost, now);
        let now = now + Duration::from_millis(retry_delay_ms(0));
        queue.add(vec![conflicted, busy], now);
        for _ in 0..12 {
            let NextPass::Run(batch) = queue.next(now) else {
                panic!("ready topics stopped");
            };
            let end = match batch.contains(&conflicted) {
                true => PassEnd::Conflict,
                false if batch.contains(&due) => return,
                false => applied(vec![busy], Vec::new()),
            };
            queue.finished(batch, end, now);
        }
        panic!("the due try never applied");
    }

    // A pass over another topic meets the same bad event again. The failed topic still gets its
    // own try at the time that was set first.
    #[test]
    fn retry_keeps_time() {
        let (mut queue, now) = (ApplyQueue::default(), Instant::now());
        queue.add(topics([1]), now);
        assert_eq!(queue.next(now), NextPass::Run(topics([1])));
        queue.finished(topics([1]), applied(Vec::new(), topics([2])), now);
        let NextPass::Wait(pause) = queue.next(now) else {
            panic!("the failed topic has no next try");
        };
        let halfway = now + pause / 2;
        queue.add(topics([1, 2]), halfway);
        assert_eq!(queue.next(halfway), NextPass::Run(topics([1])));
        queue.finished(topics([1]), applied(Vec::new(), topics([2])), halfway);
        assert_eq!(queue.next(now + pause), NextPass::Run(topics([2])));
    }
}
