//! Running a stateright model and asserting what it found.

use stateright::report::{ReportData, ReportDiscovery, Reporter};
use stateright::{Checker, Expectation, Model, Path, Property};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::hash::Hash;
use std::time::{Duration, Instant};

/// Prints each action of a trace and the state after it.
pub(crate) fn print_trace<M>(path: Path<M::State, M::Action>)
where
    M: Model,
    M::State: Debug,
    M::Action: Debug,
{
    let steps = path.into_vec();
    for (index, (_, action)) in steps.iter().enumerate() {
        let (Some(action), Some((after, _))) = (action, steps.get(index + 1)) else {
            continue;
        };
        println!("  {action:?}\n    -> {after:?}");
    }
}

/// Checks `model` breadth-first and prints the state count, the time and the
/// trace of every discovery (the last one found, not necessarily the shortest:
/// stateright overwrites it). Asserts that the `always` and `eventually`
/// properties named in `violated` have a counterexample and that the others have
/// none, and that every `sometimes` property in `metrics` has an example.
/// Returns the names of the properties with a discovery.
pub(crate) fn check<M>(
    name: &str,
    model: M,
    violated: &[&str],
    metrics: &[&str],
) -> BTreeSet<&'static str>
where
    M: Model + Send + Sync + 'static,
    M::State: Debug + Hash + Send + Sync + Clone + PartialEq + 'static,
    M::Action: Debug + Clone + PartialEq,
{
    let properties = model.properties();
    let start = Instant::now();
    let checker = model.checker().spawn_bfs().join();
    report(name, &properties, &checker, start, violated, metrics)
}

/// Maps a state to the representative of its symmetry class.
pub(crate) type Representative<M> = fn(&<M as Model>::State) -> <M as Model>::State;

/// [`check`] depth-first on all cores, for models too large to keep a
/// breadth-first frontier, reduced by `symmetry` if given.
pub(crate) fn check_large<M>(
    name: &str,
    model: M,
    symmetry: Option<Representative<M>>,
    violated: &[&str],
    metrics: &[&str],
) -> BTreeSet<&'static str>
where
    M: Model + Send + Sync + 'static,
    M::State: Debug + Hash + Send + Sync + Clone + PartialEq + 'static,
    M::Action: Debug + Clone + PartialEq,
{
    let properties = model.properties();
    let threads = std::thread::available_parallelism().map_or(1, usize::from);
    let start = Instant::now();
    let builder = model.checker().threads(threads);
    let builder = match symmetry {
        Some(representative) => builder.symmetry_fn(representative),
        None => builder,
    };
    let mut progress = Progress { name: name.to_owned(), next: PROGRESS_EVERY };
    let checker = builder.spawn_dfs().join_and_report(&mut progress);
    report(name, &properties, &checker, start, violated, metrics)
}

const PROGRESS_EVERY: Duration = Duration::from_secs(30);

/// Prints a running check's progress every [`PROGRESS_EVERY`].
struct Progress {
    name: String,
    next: Duration,
}

impl<M: Model> Reporter<M> for Progress {
    fn report_checking(&mut self, data: ReportData) {
        if !data.done && data.duration >= self.next {
            self.next += PROGRESS_EVERY;
            println!(
                "{}: {} unique states, max depth {}, {:.0?}",
                self.name, data.unique_states, data.max_depth, data.duration
            );
        }
    }

    fn report_discoveries(&mut self, _: &M, _: BTreeMap<&'static str, ReportDiscovery<M>>)
    where
        M::Action: Debug + PartialEq,
        M::State: Debug + Hash + PartialEq,
    {
    }

    fn delay(&self) -> Duration {
        Duration::from_millis(200)
    }
}

/// The assertions of [`check`].
pub(crate) fn report<M>(
    name: &str,
    properties: &[Property<M>],
    checker: &impl Checker<M>,
    start: Instant,
    violated: &[&str],
    metrics: &[&str],
) -> BTreeSet<&'static str>
where
    M: Model,
    M::State: Debug + Clone + PartialEq,
    M::Action: Debug + Clone + PartialEq,
{
    println!(
        "{name}: {} unique states, max depth {}, {:.2?}",
        checker.unique_state_count(),
        checker.max_depth(),
        start.elapsed()
    );
    let discoveries = checker.discoveries();
    for property in properties {
        if let Some(path) = discoveries.get(property.name) {
            let steps = path.clone().into_actions().len();
            println!("{name}: \"{}\", {steps} steps:", property.name);
            print_trace::<M>(path.clone());
        }
    }
    for expected in violated.iter().chain(metrics) {
        assert!(
            properties.iter().any(|property| property.name == *expected),
            "{name}: no property \"{expected}\""
        );
    }
    for property in properties {
        let found = discoveries.contains_key(property.name);
        match property.expectation {
            Expectation::Always | Expectation::Eventually => {
                if violated.contains(&property.name) {
                    assert!(
                        found,
                        "{name}: expected a counterexample of \"{}\"",
                        property.name
                    );
                } else {
                    assert!(
                        !found,
                        "{name}: unexpected counterexample of \"{}\"",
                        property.name
                    );
                }
            }
            Expectation::Sometimes => {
                if metrics.contains(&property.name) {
                    assert!(
                        found,
                        "{name}: expected an example of \"{}\"",
                        property.name
                    );
                }
            }
        }
    }
    assert!(checker.is_done(), "{name}: checking is incomplete");
    properties
        .iter()
        .map(|property| property.name)
        .filter(|name| discoveries.contains_key(name))
        .collect()
}

/// Checks `model` on all cores (depth-first with `symmetry`, else
/// breadth-first) and prints the state count, the violated `always`
/// properties, the reached `sometimes` properties and the trace of every
/// discovery. Asserts nothing: for exploring configurations.
pub(crate) fn explore<M>(name: &str, model: M, symmetry: Option<Representative<M>>)
where
    M: Model + Send + Sync + 'static,
    M::State: Debug + Hash + Send + Sync + Clone + PartialEq + 'static,
    M::Action: Debug + Clone + PartialEq,
{
    let properties = model.properties();
    let threads = std::thread::available_parallelism().map_or(1, usize::from);
    let start = Instant::now();
    let builder = model.checker().threads(threads);
    let mut progress = Progress { name: name.to_owned(), next: PROGRESS_EVERY };
    match symmetry {
        Some(representative) => summarize(
            name,
            &properties,
            &builder
                .symmetry_fn(representative)
                .spawn_dfs()
                .join_and_report(&mut progress),
            start,
        ),
        None => summarize(
            name,
            &properties,
            &builder.spawn_bfs().join_and_report(&mut progress),
            start,
        ),
    }
}

fn summarize<M>(
    name: &str,
    properties: &[Property<M>],
    checker: &impl Checker<M>,
    start: Instant,
) where
    M: Model,
    M::State: Debug + Clone + PartialEq,
    M::Action: Debug + Clone + PartialEq,
{
    println!(
        "{name}: {} unique states, max depth {}, {:.2?}, done {}",
        checker.unique_state_count(),
        checker.max_depth(),
        start.elapsed(),
        checker.is_done()
    );
    let discoveries = checker.discoveries();
    let found = |expectation: fn(&Expectation) -> bool| -> Vec<&'static str> {
        properties
            .iter()
            .filter(|p| expectation(&p.expectation) && discoveries.contains_key(p.name))
            .map(|p| p.name)
            .collect()
    };
    println!(
        "{name}: VIOLATED {:?}",
        found(|e| matches!(e, Expectation::Always | Expectation::Eventually))
    );
    println!("{name}: reached {:?}", found(|e| matches!(e, Expectation::Sometimes)));
    for property in properties {
        if let Some(path) = discoveries.get(property.name)
            && !matches!(property.expectation, Expectation::Sometimes)
        {
            let steps = path.clone().into_actions().len();
            println!("{name}: trace of \"{}\", {steps} steps:", property.name);
            print_trace::<M>(path.clone());
        }
    }
}
