use std::collections::BTreeMap;
use std::fmt::{self, Debug, Display, Formatter};
use std::future::poll_fn;
use std::mem;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};
use std::thread;

use async_trait::async_trait;
use tokio::task::yield_now;

use crate::Error;
use crate::test_util::{StoreHook, StoreOp};

/// Runtime turns a task gets to finish work it spawned, before it is taken to
/// wait for another explored task.
const SPAWNED_WORK_TURNS: usize = 32;

/// What a task or a check comes to; the error says what went wrong.
type Run = Pin<Box<dyn Future<Output = Result<(), String>>>>;

/// Parks the storage calls of explored tasks, one [`HookedStore`] hook shared
/// by every store of a [`World`]. A call made outside a task, to seed the world
/// or to check it, passes straight through.
///
/// [`HookedStore`]: crate::test_util::HookedStore
#[derive(Clone, Default)]
pub struct Gate(Arc<Mutex<Calls>>);

#[derive(Default)]
struct Calls {
    /// The task being polled.
    running: Option<usize>,
    arrivals: u64,
    /// By order of arrival; a released call leaves.
    parked: BTreeMap<u64, Call>,
    crashed: bool,
}

#[derive(Clone)]
struct Call {
    task: usize,
    description: String,
    writes: bool,
    /// Of [`StoreOp::target`].
    target: Option<String>,
    /// Its task crashed, but had sent it: it takes effect at any time from then
    /// on.
    in_flight: bool,
    waker: Option<Waker>,
}

impl Call {
    /// Whether neither call can tell which of them came first.
    fn commutes_with(&self, other: &Call) -> bool {
        let apart = |a: &str, b: &str| !a.starts_with(b) && !b.starts_with(a);
        !(self.writes || other.writes)
            || matches!((&self.target, &other.target), (Some(a), Some(b)) if apart(a, b))
    }
}

impl Gate {
    fn calls(&self) -> MutexGuard<'_, Calls> {
        self.0.lock().unwrap()
    }

    /// Whether a task of this schedule crashed, for a check that asks less of a
    /// world where one did.
    #[must_use]
    pub fn crashed(&self) -> bool {
        self.calls().crashed
    }

    fn holds_call_of(&self, task: usize) -> bool {
        self.calls().parked.values().any(|call| call.task == task)
    }

    /// Lets the parked call `id` through, returning it.
    fn release(&self, id: u64) -> Option<Call> {
        let mut call = self.calls().parked.remove(&id)?;
        if let Some(waker) = call.waker.take() {
            waker.wake();
        }
        Some(call)
    }
}

#[async_trait]
impl StoreHook for Gate {
    async fn before(&self, op: StoreOp<'_>) -> Result<(), Error> {
        let parked = {
            let mut calls = self.calls();
            calls.running.map(|task| {
                calls.arrivals += 1;
                let id = calls.arrivals;
                let call = Call {
                    task,
                    description: format!("{op:?}"),
                    writes: op.writes(),
                    target: op.target().map(str::to_string),
                    in_flight: false,
                    waker: None,
                };
                calls.parked.insert(id, call);
                Parked {
                    gate: self.clone(),
                    id,
                }
            })
        };
        if let Some(parked) = parked {
            parked.await;
        }
        Ok(())
    }
}

/// A storage call waiting for its turn, withdrawn when the task drops it.
struct Parked {
    gate: Gate,
    id: u64,
}

impl Future for Parked {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        match self.gate.calls().parked.get_mut(&self.id) {
            Some(call) => {
                call.waker = Some(cx.waker().clone());
                Poll::Pending
            }
            None => Poll::Ready(()),
        }
    }
}

impl Drop for Parked {
    fn drop(&mut self) {
        self.gate.calls().parked.remove(&self.id);
    }
}

/// One of the concurrent tasks of a [`World`]. Its error fails the schedule,
/// unless it crashed.
pub struct Task {
    name: String,
    /// `None` once it finished, or crashed with nothing left in flight.
    run: Option<Run>,
    crashed: bool,
}

impl Task {
    pub fn new(name: &str, run: impl Future<Output = Result<(), String>> + 'static) -> Self {
        Self {
            name: name.to_string(),
            run: Some(Box::pin(run)),
            crashed: false,
        }
    }
}

/// Fresh stores, the tasks to run over them, and what must hold once every task
/// finished or crashed.
pub struct World {
    tasks: Vec<Task>,
    check: Run,
}

impl World {
    pub fn new(
        tasks: Vec<Task>,
        check: impl Future<Output = Result<(), String>> + 'static,
    ) -> Self {
        Self {
            tasks,
            check: Box::pin(check),
        }
    }
}

/// Runs a few concurrent tasks under every order their storage calls can take,
/// depth first, rebuilding the world for each.
///
/// Only storage calls interleave: what a task does between two of them is one
/// step. Of the orders in which one task makes two calls at once, with nothing
/// between them and no way to tell which came first, only one is tried.
///
/// The world must be deterministic, so it belongs on a [`MemoryStore`], whose
/// calls are atomic, on a single-threaded runtime.
///
/// [`MemoryStore`]: crate::test_util::MemoryStore
#[derive(Clone, Copy, Debug, Default)]
pub struct Explorer {
    /// How many times one schedule may switch away from a task that could go
    /// on. Unbounded when `None`, which only a handful of calls can afford: two
    /// tasks of 10 calls already make 184,756 schedules.
    pub max_preemptions: Option<usize>,
    /// How many tasks one schedule may drop for good, each before any of its
    /// storage calls. The writes it waits for then never happen, or they all
    /// still land, each at any later point.
    pub max_crashes: usize,
}

/// A schedule that broke the world. `Debug` prints as `Display` does, so that
/// an `unwrap` shows the schedule.
pub struct Failure {
    pub error: String,
    /// The schedule, one storage call or crash per step.
    pub steps: Vec<String>,
    /// Schedules explored, this one included.
    pub explored: usize,
}

impl Display for Failure {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        writeln!(f, "schedule {} failed: {}", self.explored, self.error)?;
        write_steps(f, &self.steps)
    }
}

impl Debug for Failure {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(self, f)
    }
}

fn write_steps(out: &mut impl fmt::Write, steps: &[String]) -> fmt::Result {
    for (index, step) in steps.iter().enumerate() {
        writeln!(out, "{:>4}. {step}", index + 1)?;
    }
    Ok(())
}

/// Which move a schedule makes at one point, and among how many.
struct Choice {
    taken: usize,
    among: usize,
}

enum Move {
    Release {
        id: u64,
        task: usize,
    },
    /// Drop a task and the calls it waits for.
    Crash {
        task: usize,
    },
    /// Drop a task, but not the writes it waits for.
    Cancel {
        task: usize,
    },
    /// Let a write of a cancelled task take effect.
    Land {
        id: u64,
        task: usize,
    },
}

impl Explorer {
    /// Explores `build`'s world, returning the number of schedules.
    ///
    /// # Errors
    /// The first schedule under which a task or the check failed.
    pub async fn run(&self, build: impl AsyncFn(Gate) -> World) -> Result<usize, Failure> {
        let mut path = Vec::new();
        let mut explored = 0;
        loop {
            let gate = Gate::default();
            let World { tasks, check } = build(gate.clone()).await;
            let mut schedule = Schedule {
                gate,
                moved: vec![true; tasks.len()],
                tasks,
                last: None,
                last_call: None,
                preemptions: self.max_preemptions,
                crashes: self.max_crashes,
                steps: Vec::new(),
            };
            let result = match schedule.follow(&mut path).await {
                // Another schedule does the same.
                Ok(false) => Ok(()),
                Ok(true) => {
                    explored += 1;
                    check.await
                }
                Err(error) => {
                    explored += 1;
                    Err(error)
                }
            };
            if let Err(error) = result {
                return Err(Failure {
                    error,
                    steps: mem::take(&mut schedule.steps),
                    explored,
                });
            }

            // The next schedule differs at the last point with a move left.
            while path
                .pop_if(|choice| choice.taken + 1 == choice.among)
                .is_some()
            {}
            match path.last_mut() {
                Some(choice) => choice.taken += 1,
                None => return Ok(explored),
            }
        }
    }
}

/// One run of a world.
struct Schedule {
    gate: Gate,
    tasks: Vec<Task>,
    /// The tasks that got further since the last released call. Only these may
    /// crash: a parked task is as good as crashed for as long as others run, so
    /// crashing it later would repeat a schedule.
    moved: Vec<bool>,
    /// The task whose call was released last.
    last: Option<usize>,
    /// That call, unless something else happened since.
    last_call: Option<(u64, Call)>,
    preemptions: Option<usize>,
    crashes: usize,
    steps: Vec<String>,
}

impl Schedule {
    /// Makes the moves of `path`, then the first one possible at every further
    /// point, adding each to `path`, until every task is over. `false` when it
    /// stops before, for only orders that others cover are left.
    async fn follow(&mut self, path: &mut Vec<Choice>) -> Result<bool, String> {
        for depth in 0.. {
            self.settle().await?;
            let moves = self.moves();
            if moves.is_empty() {
                break;
            }
            if depth == path.len() {
                path.push(Choice {
                    taken: 0,
                    among: moves.len(),
                });
            }
            let Choice { taken, among } = path[depth];
            if among != moves.len() {
                return Err(format!(
                    "the world is not deterministic: step {} had {among} moves, now {}",
                    depth + 1,
                    moves.len()
                ));
            }
            self.make(&moves[taken]).await?;
        }
        Ok(self.gate.calls().parked.is_empty())
    }

    /// The moves possible now, those of the last task first.
    fn moves(&self) -> Vec<Move> {
        let calls = self.gate.calls();
        let parked = || {
            let live = |call: &Call| !self.tasks[call.task].crashed;
            let parked = calls.parked.iter().filter(move |(_, call)| live(call));
            parked.map(|(id, call)| (*id, call.task))
        };
        // Swapping the two makes a schedule that comes earlier.
        let is_repeated = |id: u64| {
            self.last_call.as_ref().is_some_and(|(last, call)| {
                let parked = &calls.parked[&id];
                id < *last && call.task == parked.task && parked.commutes_with(call)
            })
        };
        let is_last = |task: usize| self.last == Some(task);
        let last_can_go_on = parked().any(|(_, task)| is_last(task));

        let mut moves: Vec<Move> = parked()
            .filter(|(id, task)| is_last(*task) && !is_repeated(*id))
            .map(|(id, task)| Move::Release { id, task })
            .collect();
        if !last_can_go_on || self.preemptions != Some(0) {
            let others = parked().filter(|(_, task)| !is_last(*task));
            moves.extend(others.map(|(id, task)| Move::Release { id, task }));
        }
        let in_flight = calls.parked.iter().filter(|(_, call)| call.in_flight);
        moves.extend(in_flight.map(|(id, call)| Move::Land {
            id: *id,
            task: call.task,
        }));
        if self.crashes > 0 {
            let begun = (0..self.tasks.len()).filter(|task| self.moved[*task]);
            for task in begun {
                if parked().any(|(_, parked)| parked == task) {
                    moves.push(Move::Crash { task });
                }
                let writes = |call: &Call| call.writes && call.task == task;
                if !self.tasks[task].crashed && calls.parked.values().any(writes) {
                    moves.push(Move::Cancel { task });
                }
            }
        }
        moves
    }

    async fn make(&mut self, chosen: &Move) -> Result<(), String> {
        self.last_call = None;
        match *chosen {
            Move::Release { id, task } => {
                let switches = self.last.is_some_and(|last| {
                    last != task && !self.tasks[last].crashed && self.gate.holds_call_of(last)
                });
                if switches && let Some(preemptions) = &mut self.preemptions {
                    *preemptions -= 1;
                }
                self.last = Some(task);
                self.moved.fill(false);
                self.last_call = self.release(id, task, "").map(|call| (id, call));
                poll_fn(|cx| Poll::Ready(self.poll_task(task, cx))).await
            }
            Move::Crash { task } => {
                self.crash(task, |_| false);
                Ok(())
            }
            Move::Cancel { task } => {
                self.crash(task, |call| call.writes);
                Ok(())
            }
            Move::Land { id, task } => {
                self.moved.fill(false);
                self.release(id, task, "at last, ");
                // The call only takes effect once polled. What its task makes of
                // the answer, or calls next, never happens.
                let _ = poll_fn(|cx| Poll::Ready(self.poll_task(task, cx))).await;
                self.moved[task] = false;
                self.forget_landed(task);
                Ok(())
            }
        }
    }

    fn release(&mut self, id: u64, task: usize, how: &str) -> Option<Call> {
        let call = self.gate.release(id);
        let what = call.as_ref().map_or("", |call| &call.description);
        self.steps
            .push(format!("{}: {how}{what}", self.tasks[task].name));
        call
    }

    /// Stops `task` for good, but for those of the calls it waits for that
    /// `may_land`.
    fn crash(&mut self, task: usize, may_land: impl Fn(&Call) -> bool) {
        self.crashes -= 1;
        let mut waiting = Vec::new();
        let mut landing = Vec::new();
        {
            let mut calls = self.gate.calls();
            calls.crashed = true;
            let waited_for = calls.parked.values_mut().filter(|call| call.task == task);
            for call in waited_for {
                call.in_flight = may_land(call);
                let list = if call.in_flight {
                    &mut landing
                } else {
                    &mut waiting
                };
                list.push(call.description.clone());
            }
        }
        let name = &self.tasks[task].name;
        let step = if landing.is_empty() {
            format!("{name}: crashed before {}", waiting.join(" and "))
        } else {
            format!("{name}: crashed, leaving {}", landing.join(" and "))
        };
        self.steps.push(step);
        self.tasks[task].crashed = true;
        self.forget_landed(task);
    }

    /// Drops a crashed task once nothing it sent can land any more.
    fn forget_landed(&mut self, task: usize) {
        let in_flight = |call: &Call| call.in_flight && call.task == task;
        if !self.gate.calls().parked.values().any(in_flight) {
            self.tasks[task].run = None;
        }
    }

    /// Runs `task` up to its next storage calls, or to its end.
    fn poll_task(&mut self, task: usize, cx: &mut Context<'_>) -> Result<(), String> {
        let Task { name, run, .. } = &mut self.tasks[task];
        let Some(running) = run else {
            return Ok(());
        };
        self.moved[task] = true;
        self.gate.calls().running = Some(task);
        let polled = running.as_mut().poll(cx);
        self.gate.calls().running = None;
        match polled {
            Poll::Pending => Ok(()),
            Poll::Ready(result) => {
                *run = None;
                result.map_err(|e| format!("{name}: {e}"))
            }
        }
    }

    /// Polls the tasks that wait for something other than a storage call, and
    /// tells whether any still does.
    fn poll_waiting(&mut self, cx: &mut Context<'_>) -> Result<bool, String> {
        let mut waiting = false;
        for task in 0..self.tasks.len() {
            if !self.tasks[task].crashed && !self.gate.holds_call_of(task) {
                self.poll_task(task, cx)?;
                waiting |= self.tasks[task].run.is_some() && !self.gate.holds_call_of(task);
            }
        }
        Ok(waiting)
    }

    /// Brings every task to its next storage calls, but for those waiting for
    /// another task to go on.
    async fn settle(&mut self) -> Result<(), String> {
        for _ in 0..SPAWNED_WORK_TURNS {
            if !poll_fn(|cx| Poll::Ready(self.poll_waiting(cx))).await? {
                return Ok(());
            }
            yield_now().await;
        }
        poll_fn(|cx| match self.poll_waiting(cx) {
            // No other task can go on either, so only the runtime can help.
            Ok(true) if self.gate.calls().parked.is_empty() => Poll::Pending,
            settled => Poll::Ready(settled.map(|_| ())),
        })
        .await
    }
}

impl Drop for Schedule {
    /// A panic in a task or a check unwinds past [`Failure`], so its schedule
    /// goes out from here.
    fn drop(&mut self) {
        if thread::panicking() {
            let mut steps = String::new();
            let _ = write_steps(&mut steps, &self.steps);
            eprintln!("this schedule panicked:\n{steps}");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::BTreeSet;
    use std::rc::Rc;

    use bytes::Bytes;
    use futures_util::TryStreamExt;
    use tokio::sync::Mutex as AsyncMutex;
    use tokio::{join, spawn};

    use super::*;
    use crate::ObjectStore;
    use crate::test_util::{HookedStore, ListingStep, MemoryStore};

    fn store(gate: Gate) -> Arc<dyn ObjectStore> {
        Arc::new(HookedStore::new(Arc::new(MemoryStore::default()), gate))
    }

    async fn put(store: &dyn ObjectStore, key: &str, value: &str) -> Result<(), String> {
        store
            .put(key, Bytes::copy_from_slice(value.as_bytes()))
            .await
            .map_err(|e| e.to_string())
    }

    async fn count(store: &dyn ObjectStore) -> Result<usize, String> {
        let raw = store.get("count").await.map_err(|e| e.to_string())?;
        String::from_utf8_lossy(&raw)
            .parse()
            .map_err(|e| format!("count: {e}"))
    }

    /// Loses an update when both tasks read before either writes.
    async fn racy_increment(store: Arc<dyn ObjectStore>) -> Result<(), String> {
        let read = count(&*store).await?;
        put(&*store, "count", &(read + 1).to_string()).await
    }

    async fn racy_counter(gate: Gate) -> World {
        let store = store(gate);
        put(&*store, "count", "0").await.unwrap();
        let tasks = ["a", "b"].map(|name| Task::new(name, racy_increment(store.clone())));
        World::new(tasks.into(), async move {
            match count(&*store).await? {
                2 => Ok(()),
                n => Err(format!("2 increments counted as {n}")),
            }
        })
    }

    /// Each task writes `calls` keys of its own.
    fn independent_writers(gate: Gate, calls: usize) -> World {
        let store = store(gate);
        let tasks = ["a", "b"].map(|name| {
            let store = store.clone();
            Task::new(name, async move {
                for call in 0..calls {
                    put(&*store, &format!("written/{name}.{call}"), "").await?;
                }
                Ok(())
            })
        });
        World::new(tasks.into(), async move {
            let written = store.list("written", 100, None).await.unwrap().items;
            if written.len() == 2 * calls {
                Ok(())
            } else {
                Err(format!("only {written:?} landed"))
            }
        })
    }

    #[tokio::test]
    async fn a_lost_update_is_found_and_its_schedule_told() {
        let failure = Explorer::default()
            .run(racy_counter)
            .await
            .expect_err("some schedule loses an update");

        assert_eq!(
            failure.to_string(),
            "schedule 2 failed: 2 increments counted as 1\n   \
             1. a: Get { key: \"count\" }\n   \
             2. b: Get { key: \"count\" }\n   \
             3. b: Put { key: \"count\" }\n   \
             4. a: Put { key: \"count\" }\n"
        );
    }

    #[tokio::test]
    async fn a_correct_world_holds_under_every_order() {
        for (calls, orders) in [(1, 2), (2, 6), (3, 20)] {
            let explored = Explorer::default()
                .run(async |gate| independent_writers(gate, calls))
                .await
                .unwrap();
            assert_eq!(explored, orders, "2 tasks of {calls} calls");
        }
    }

    #[tokio::test]
    async fn a_preemption_bound_cuts_the_orders_that_switch_more() {
        let explored = async |max_preemptions| {
            Explorer {
                max_preemptions,
                ..Explorer::default()
            }
            .run(async |gate| independent_writers(gate, 2))
            .await
            .unwrap()
        };
        assert_eq!(explored(Some(0)).await, 2, "one task, then the other");
        assert_eq!(explored(Some(1)).await, 4);
        assert_eq!(explored(Some(2)).await, 6, "all of them");
    }

    #[tokio::test]
    async fn a_crash_is_tried_before_every_call() {
        let replace = async |gate| {
            let store = store(gate);
            put(&*store, "count", "1").await.unwrap();
            let replacer = store.clone();
            let task = Task::new("replace", async move {
                replacer.delete("count").await.map_err(|e| e.to_string())?;
                put(&*replacer, "count", "2").await
            });
            World::new(vec![task], async move { count(&*store).await.map(|_| ()) })
        };
        let crashing = Explorer {
            max_crashes: 1,
            ..Explorer::default()
        };

        assert_eq!(Explorer::default().run(replace).await.unwrap(), 1);
        let failure = crashing.run(replace).await.expect_err("a crash loses it");
        assert_eq!(
            failure.steps,
            [
                "replace: Delete { key: \"count\" }",
                "replace: crashed before Put { key: \"count\" }",
            ]
        );
    }

    /// What a reader sees of the write of a task that crashed: nothing, or the
    /// write from any point on.
    #[tokio::test]
    async fn a_write_in_flight_at_a_crash_may_land_at_any_later_point() {
        let seen = Rc::new(RefCell::new(BTreeSet::new()));
        Explorer {
            max_crashes: 1,
            ..Explorer::default()
        }
        .run(async |gate| {
            let store = store(gate.clone());
            let (writer, reader) = (store.clone(), store.clone());
            let reads = Rc::new(RefCell::new(Vec::new()));
            let (reading, seen) = (reads.clone(), seen.clone());
            let tasks = vec![
                Task::new("write", async move {
                    put(&*writer, "late", "").await?;
                    put(&*writer, "never after a crash", "").await
                }),
                Task::new("read", async move {
                    for _ in 0..2 {
                        let there = reader.exists("late").await.map_err(|e| e.to_string())?;
                        reading.borrow_mut().push(there);
                    }
                    Ok(())
                }),
            ];
            World::new(tasks, async move {
                let mut reads = reads.take();
                let after = store.exists("never after a crash").await.unwrap();
                // Leaves the schedules where the writer lost its first write.
                if gate.crashed() && !after && reads.len() == 2 {
                    reads.push(store.exists("late").await.unwrap());
                    seen.borrow_mut().insert(reads);
                }
                Ok(())
            })
        })
        .await
        .unwrap();
        assert_eq!(
            seen.take(),
            BTreeSet::from([
                vec![false, false, false],
                vec![false, false, true],
                vec![false, true, true],
                vec![true, true, true],
            ])
        );
    }

    /// Crashing one task before or after the other's only call leaves the same
    /// world: 2 orders remain, 2 crashes, and 2 places for the write of each
    /// task that crashed to land.
    #[tokio::test]
    async fn equivalent_crashes_are_tried_once() {
        let explored = Explorer {
            max_crashes: 1,
            ..Explorer::default()
        }
        .run(async |gate| {
            let store = store(gate);
            let tasks = ["a", "b"].map(|name| {
                let store = store.clone();
                Task::new(name, async move { put(&*store, name, "").await })
            });
            World::new(tasks.into(), async { Ok(()) })
        })
        .await
        .unwrap();
        assert_eq!(explored, 8);
    }

    #[tokio::test]
    async fn joined_calls_take_their_turns_one_by_one() {
        let explored = Explorer::default()
            .run(async |gate| {
                let store = store(gate);
                let (both, other) = (store.clone(), store);
                let tasks = vec![
                    Task::new("both", async move {
                        let (a, b) = join!(put(&*both, "a", ""), put(&*both, "b", ""));
                        a.and(b)
                    }),
                    Task::new("other", async move { put(&*other, "c", "").await }),
                ];
                World::new(tasks, async { Ok(()) })
            })
            .await
            .unwrap();
        assert_eq!(explored, 4, "but a and b with nothing between them");
    }

    /// A listing beside the write of a key may miss it.
    #[tokio::test]
    async fn joined_calls_that_may_tell_which_came_first_take_both_orders() {
        let seen = Rc::new(RefCell::new(BTreeSet::new()));
        Explorer::default()
            .run(async |gate| {
                let (store, seen) = (store(gate), seen.clone());
                let task = Task::new("both", async move {
                    let listed = store.list("held", 10, None);
                    let (put, listed) = join!(put(&*store, "held/key", ""), listed);
                    seen.borrow_mut().insert(listed.unwrap().items.len());
                    put
                });
                World::new(vec![task], async { Ok(()) })
            })
            .await
            .unwrap();
        assert_eq!(seen.take(), BTreeSet::from([0, 1]));
    }

    /// The only key moves from a directory, and a page, still to be listed to
    /// one already listed.
    #[tokio::test]
    async fn a_listing_by_steps_can_miss_a_key_that_moves() {
        let explored = async |listing_step| {
            Explorer::default()
                .run(async |gate| {
                    let memory = Arc::new(MemoryStore::default());
                    put(&*memory, "held/m/other", "").await.unwrap();
                    put(&*memory, "held/z/key", "").await.unwrap();
                    let store = Arc::new(HookedStore::listing_by(listing_step, memory, gate));
                    let lister = store.clone();
                    let tasks = vec![
                        Task::new("list", async move {
                            let found = lister.list_in_order("held").try_collect().await;
                            let keys: Vec<String> = found.map_err(|e| e.to_string())?;
                            match keys.as_slice() {
                                [_] => Err("the key is nowhere".to_string()),
                                _ => Ok(()),
                            }
                        }),
                        Task::new("move", async move {
                            put(&*store, "held/a/key", "").await?;
                            store.delete("held/z/key").await.map_err(|e| e.to_string())
                        }),
                    ];
                    World::new(tasks, async { Ok(()) })
                })
                .await
        };
        explored(ListingStep::Whole).await.unwrap();
        for step in [ListingStep::Directory, ListingStep::Page(1)] {
            let failure = explored(step).await.expect_err("the listing is a snapshot");
            assert!(failure.error.contains("nowhere"), "{step:?}: {failure}");
        }
    }

    /// Neither a lock another task holds across a call nor a spawned task may
    /// stall the exploration.
    #[tokio::test]
    async fn a_task_may_wait_for_another_or_for_spawned_work() {
        Explorer::default()
            .run(async |gate| {
                let store = store(gate);
                put(&*store, "count", "0").await.unwrap();
                let lock = Arc::new(AsyncMutex::new(()));
                let tasks = ["a", "b"].map(|name| {
                    let (store, lock) = (store.clone(), lock.clone());
                    Task::new(name, async move {
                        let _held = lock.lock().await;
                        spawn(yield_now()).await.map_err(|e| e.to_string())?;
                        racy_increment(store).await
                    })
                });
                World::new(tasks.into(), async move {
                    match count(&*store).await? {
                        2 => Ok(()),
                        n => Err(format!("2 locked increments counted as {n}")),
                    }
                })
            })
            .await
            .unwrap();
    }
}
