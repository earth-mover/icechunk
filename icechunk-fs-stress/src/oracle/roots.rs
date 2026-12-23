//! Storage mode: checks the catalog roots the run left against every logged attempt
//! and every reader's observation.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fs, io,
    path::Path,
};

use anyhow::Context as _;
use icechunk::format::v3::ids::{
    CATALOG_CREATED, CATALOG_ROOTS_DIR, RECENT, catalog_root_path,
};
use icechunk_fs::fault_injection::nudge;
use uuid::Uuid;

use crate::{
    log::{LogName, Op, OpResult, Record},
    oracle::{History, Verdict, Violation, Warning, clock_allowance_ms, intents},
    recovery::{is_nfs, is_temporary},
    storage_mode::{Created, INIT_WRITER, RootPayload, root_number},
};

/// The roots under a storage root, by number, as read from its files.
#[derive(Debug)]
struct Roots {
    created: Created,
    roots: BTreeMap<u64, (Vec<u8>, RootPayload)>,
}

impl Roots {
    fn first(&self) -> u64 {
        self.created.n
    }

    fn intent(&self, n: u64) -> Option<Uuid> {
        self.roots.get(&n).map(|(_, payload)| payload.intent)
    }
}

/// Checks the catalog of the storage root `storage` against `history`:
/// - the roots are contiguous from `catalog/created`'s, each built on the one before,
///   on its token and on its change, and each a decodable [`RootPayload`], and every
///   root a reader saw still holds what it saw ([`Violation::BrokenChain`]);
/// - no reader went back ([`Violation::ReaderWentBack`]), and none found a root
///   older than one acknowledged before its search began ([`Violation::StaleRead`]
///   on a local filesystem, [`Warning::StaleRead`] on a network one);
/// - no two attempts were acknowledged for one root ([`Violation::DoubleAck`]), and
///   the root of every other acknowledged attempt holds its intent
///   ([`Violation::LostUpdate`]);
/// - an attempt that conflicted didn't land ([`Violation::FalseConflict`] on a local
///   filesystem, [`Warning::LostReplyConflict`] on a network one), one "not applied"
///   didn't land ([`Violation::NotAppliedLanded`]), and one that failed otherwise
///   may have ([`Warning::AmbiguousErrorLanded`]);
/// - the storage's answers to the creates match the roots
///   ([`Violation::MisreportedCreate`] on a local filesystem,
///   [`Warning::MisreportedCreate`] on a network one);
/// - no writer found the history forked ([`Violation::CatalogCorrupted`]);
/// - every root after the first is explained by an attempt logged for it, and the
///   first is `init`'s ([`Violation::Phantom`]);
/// - `recent`, if it exists, holds exactly the bytes of the root it names
///   ([`Violation::RecentNamesNoRoot`]).
///
/// `Err` only if the storage root can't be read.
pub fn check_roots(
    storage: &Path,
    history: &History,
    network_fs: bool,
    verdict: &mut Verdict,
) -> anyhow::Result<()> {
    let Some(roots) = read_roots(storage, verdict)? else { return Ok(()) };
    check_chain(&roots, verdict);
    check_readers(&roots, history, network_fs, verdict);
    check_attempts(&roots, history, network_fs, verdict);
    check_corruption(history, verdict);
    check_recent(storage, &roots, verdict)?;
    verdict.stats.chain_len = roots.roots.len() as u64;
    Ok(())
}

fn broken(verdict: &mut Verdict, detail: String) {
    verdict.violations.push(Violation::BrokenChain { detail });
}

/// `None` if `catalog/created` is missing or malformed, a [`Violation::BrokenChain`].
fn read_roots(storage: &Path, verdict: &mut Verdict) -> anyhow::Result<Option<Roots>> {
    let created = match read_optional(&storage.join(CATALOG_CREATED))? {
        None => {
            broken(verdict, format!("{CATALOG_CREATED} is missing"));
            return Ok(None);
        }
        Some(bytes) => match Created::parse(&bytes) {
            Ok(created) => created,
            Err(err) => {
                broken(verdict, format!("{err:#}"));
                return Ok(None);
            }
        },
    };
    let mut roots = Roots { created, roots: BTreeMap::new() };
    for key in files_under(storage, CATALOG_ROOTS_DIR)? {
        let name = key.rsplit('/').next().unwrap_or_default();
        if is_temporary(name) || is_nfs(name) {
            continue;
        }
        let Some(n) = name.parse::<u64>().ok().filter(|n| catalog_root_path(*n) == key)
        else {
            broken(verdict, format!("{key} isn't the path of a root"));
            continue;
        };
        let bytes = fs::read(storage.join(&key))
            .with_context(|| format!("reading {}", storage.join(&key).display()))?;
        match RootPayload::decode(&bytes) {
            Ok(payload) => {
                roots.roots.insert(n, (bytes, payload));
            }
            Err(err) => broken(verdict, format!("root {n}: {err:#}")),
        }
    }
    Ok(Some(roots))
}

fn read_optional(path: &Path) -> anyhow::Result<Option<Vec<u8>>> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err).with_context(|| format!("reading {}", path.display())),
    }
}

/// The `/`-separated keys of the files under `storage/dir`, as `dir/...`. Each
/// directory is nudged before it is listed: on a network filesystem a cached
/// listing can miss the roots another host created.
fn files_under(storage: &Path, dir: &str) -> anyhow::Result<Vec<String>> {
    let mut keys = Vec::new();
    let mut pending = vec![dir.to_owned()];
    while let Some(dir) = pending.pop() {
        let path = storage.join(&dir);
        nudge(&path);
        let entries = match fs::read_dir(&path) {
            Ok(entries) => entries,
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(err) => {
                return Err(err).with_context(|| format!("listing {}", path.display()));
            }
        };
        for entry in entries {
            let entry = entry.with_context(|| format!("listing {}", path.display()))?;
            let name = entry.file_name().to_string_lossy().into_owned();
            let key = format!("{dir}/{name}");
            if entry.file_type()?.is_dir() {
                pending.push(key);
            } else {
                keys.push(key);
            }
        }
    }
    Ok(keys)
}

fn check_chain(roots: &Roots, verdict: &mut Verdict) {
    let first = roots.first();
    if !roots.roots.contains_key(&first) {
        broken(verdict, format!("the first root {first} is missing"));
    }
    for (&n, (_, payload)) in &roots.roots {
        if n < first {
            broken(verdict, format!("root {n} is before the first root {first}"));
            continue;
        }
        // the token and the intent of what it must be built on
        let below = if n == first {
            if payload.base.is_some() {
                broken(
                    verdict,
                    format!("the first root {n} has base {:?}", payload.base),
                );
            }
            Some((roots.created.token, Uuid::nil()))
        } else {
            if payload.base != Some(n - 1) {
                broken(verdict, format!("root {n} has base {:?}", payload.base));
            }
            match roots.roots.get(&(n - 1)) {
                Some((_, below)) => Some((below.token, below.intent)),
                None => {
                    broken(verdict, format!("root {} before root {n} is missing", n - 1));
                    None
                }
            }
        };
        let Some((token, intent)) = below else { continue };
        if token != payload.base_token {
            broken(
                verdict,
                format!("root {n} isn't built on the token of the one below it"),
            );
        }
        if intent != payload.base_intent {
            broken(
                verdict,
                format!(
                    "root {n} is built on the change {}, but the root below it holds {intent}",
                    payload.base_intent
                ),
            );
        }
    }
}

/// A reader's observation, in its log's order.
struct Observation<'a> {
    log: &'a LogName,
    t_start_ms: i64,
    n: u64,
    intent: Uuid,
    dropped: bool,
}

/// Every root a reader saw still holds the intent it saw, in every observation; no
/// reader went back without dropping the root it had; none found a root older than
/// one acknowledged, by more than the clock allowance, before its search began.
fn check_readers(
    roots: &Roots,
    history: &History,
    network_fs: bool,
    verdict: &mut Verdict,
) {
    let observations: Vec<Observation<'_>> = history
        .worker_records()
        .filter_map(|(log, record)| match record {
            Record::Read { t_start_ms, n, intent, dropped, .. } => Some(Observation {
                log,
                t_start_ms: *t_start_ms,
                n: *n,
                intent: *intent,
                dropped: *dropped,
            }),
            _ => None,
        })
        .collect();
    let seen: BTreeSet<(u64, Uuid)> =
        observations.iter().map(|seen| (seen.n, seen.intent)).collect();
    for (n, intent) in seen {
        let detail = match roots.roots.get(&n) {
            Some((_, payload)) if payload.intent == intent => continue,
            Some((_, payload)) => {
                format!(
                    "a reader saw root {n} with intent {intent}; it holds {}",
                    payload.intent
                )
            }
            None => format!("a reader saw root {n} with intent {intent}; it is missing"),
        };
        broken(verdict, detail);
    }

    let mut newest: HashMap<&LogName, u64> = HashMap::new();
    for seen in &observations {
        match newest.insert(seen.log, seen.n) {
            Some(before) if seen.n < before && !seen.dropped => {
                verdict.violations.push(Violation::ReaderWentBack {
                    detail: format!(
                        "reader {}.{}.{} found root {} after root {before}",
                        seen.log.tag,
                        seen.log.slot,
                        seen.log.incarnation.unwrap_or_default(),
                        seen.n
                    ),
                });
            }
            _ => {}
        }
    }

    // the newest root acknowledged by each time, in time order
    let numbers: HashMap<Uuid, u64> = history
        .worker_records()
        .filter_map(|(_, record)| match record {
            Record::Intent { id, op: Op::Create { n }, .. } => Some((*id, *n)),
            _ => None,
        })
        .collect();
    let mut acked: Vec<(i64, u64)> = history
        .worker_records()
        .filter_map(|(_, record)| match record {
            Record::Outcome { t_ms, id, result: OpResult::Ack { .. } } => {
                numbers.get(id).map(|n| (*t_ms, *n))
            }
            _ => None,
        })
        .collect();
    acked.sort_unstable();
    let mut max = 0;
    for (_, n) in &mut acked {
        max = max.max(*n);
        *n = max;
    }
    let allowance = clock_allowance_ms(history);
    for seen in &observations {
        let before = seen.t_start_ms - allowance;
        let k = acked.partition_point(|(t_ms, _)| *t_ms < before);
        let Some(&(t_ms, n)) = k.checked_sub(1).and_then(|k| acked.get(k)) else {
            continue;
        };
        if seen.n < n {
            let detail = format!(
                "a reader's search that began at {} found root {}, though root {n} was \
                 acknowledged by {t_ms}",
                seen.t_start_ms, seen.n
            );
            if network_fs {
                verdict.warnings.push(Warning::StaleRead { detail });
            } else {
                verdict.violations.push(Violation::StaleRead { detail });
            }
        }
    }
}

fn check_attempts(
    roots: &Roots,
    history: &History,
    network_fs: bool,
    verdict: &mut Verdict,
) {
    let held = |n: u64, id: Uuid| roots.intent(n) == Some(id);
    let mut acks: BTreeMap<u64, Vec<Uuid>> = BTreeMap::new();
    let mut attempted: HashMap<Uuid, u64> = HashMap::new();
    for (id, (op, outcome, _)) in intents(history, verdict) {
        let Op::Create { n } = op else {
            verdict.violations.push(Violation::Harness {
                detail: format!("storage mode logged the intent {id} of {op:?}"),
            });
            continue;
        };
        attempted.insert(id, n);
        verdict.stats.intents += 1;
        match outcome {
            Some(OpResult::Ack { .. }) => {
                verdict.stats.acks += 1;
                acks.entry(n).or_default().push(id);
            }
            Some(OpResult::Conflict) => {
                verdict.stats.conflicts += 1;
                if held(n, id) {
                    if network_fs {
                        verdict.warnings.push(Warning::LostReplyConflict { id });
                    } else {
                        verdict
                            .violations
                            .push(Violation::FalseConflict { id, landed_twice: false });
                    }
                }
            }
            Some(OpResult::ReadOnly { .. }) => {
                verdict.violations.push(Violation::Harness {
                    detail: format!("storage mode logged the refusal of {id}"),
                });
            }
            Some(result) => {
                verdict.stats.errors += 1;
                match result {
                    OpResult::NotApplied { .. } => {
                        verdict.stats.not_applied += 1;
                        if held(n, id) {
                            verdict.violations.push(Violation::NotAppliedLanded { id });
                        }
                    }
                    OpResult::OutcomeUnknown { .. } => {
                        verdict.stats.outcome_unknown += 1;
                        if held(n, id) {
                            verdict.warnings.push(Warning::AmbiguousErrorLanded { id });
                        }
                    }
                    _ => {
                        if held(n, id) {
                            verdict.warnings.push(Warning::AmbiguousErrorLanded { id });
                        }
                    }
                }
            }
            None => verdict.stats.unresolved += 1,
        }
    }
    for (n, ids) in acks {
        if let [id] = ids[..] {
            if !held(n, id) {
                verdict.violations.push(Violation::LostUpdate {
                    id,
                    detail: format!("acknowledged, but root {n} doesn't hold it"),
                });
            }
        } else {
            verdict.violations.push(Violation::DoubleAck { n, ids });
        }
    }
    check_create_answers(roots, history, &attempted, network_fs, verdict);
    for (&n, (_, payload)) in &roots.roots {
        let what = if n == roots.first() {
            if payload.writer == INIT_WRITER && payload.intent.is_nil() {
                continue;
            }
            format!("the first root {n} is {}'s, not {INIT_WRITER}'s", payload.writer)
        } else {
            match attempted.get(&payload.intent) {
                Some(&attempt) if attempt == n => continue,
                Some(attempt) => format!(
                    "root {n} holds {}'s intent {}, logged for root {attempt}",
                    payload.writer, payload.intent
                ),
                None => format!(
                    "root {n} holds {}'s intent {}, which no log has",
                    payload.writer, payload.intent
                ),
            }
        };
        verdict.violations.push(Violation::Phantom { what });
    }
}

/// The storage answered "created" for a root that holds another intent, or "exists"
/// for one that holds the attempt's own.
fn check_create_answers(
    roots: &Roots,
    history: &History,
    attempted: &HashMap<Uuid, u64>,
    network_fs: bool,
    verdict: &mut Verdict,
) {
    let mut reported = HashSet::new();
    for (_, record) in history.worker_records() {
        let Record::CreateAnswer { id, created, .. } = record else { continue };
        let Some(&n) = attempted.get(id) else {
            verdict.violations.push(Violation::Harness {
                detail: format!("a create answer for {id}, which has no intent"),
            });
            continue;
        };
        let Some(holds) = roots.intent(n) else { continue };
        let detail = match (*created, holds == *id) {
            (true, false) => format!("created root {n}, which holds {holds}"),
            (false, true) => {
                format!("root {n} existed, but it holds this attempt's root")
            }
            _ => continue,
        };
        if !reported.insert((*id, *created)) {
            continue;
        }
        let detail = format!("the storage answered that it {detail}");
        if network_fs {
            verdict.warnings.push(Warning::MisreportedCreate { id: *id, detail });
        } else {
            verdict.violations.push(Violation::MisreportedCreate { id: *id, detail });
        }
    }
}

fn check_corruption(history: &History, verdict: &mut Verdict) {
    for (_, record) in history.worker_records() {
        if let Record::Corrupted { message, .. } = record {
            verdict
                .violations
                .push(Violation::CatalogCorrupted { detail: message.clone() });
        }
    }
}

fn check_recent(
    storage: &Path,
    roots: &Roots,
    verdict: &mut Verdict,
) -> anyhow::Result<()> {
    let Some(bytes) = read_optional(&storage.join(RECENT))? else { return Ok(()) };
    let detail = match RootPayload::decode(&bytes)
        .and_then(|payload| root_number(&payload, roots.first()))
    {
        Err(err) => format!("{RECENT} doesn't name a root: {err:#}"),
        Ok(n) => match roots.roots.get(&n) {
            Some((root, _)) if *root == bytes => return Ok(()),
            Some(_) => format!("{RECENT} names root {n} but differs from it"),
            None => format!("{RECENT} names root {n}, which doesn't exist"),
        },
    };
    verdict.violations.push(Violation::RecentNamesNoRoot { detail });
    Ok(())
}
