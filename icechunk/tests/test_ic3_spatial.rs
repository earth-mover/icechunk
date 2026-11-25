//! Spatial indexes: an `xz2` index and `intersects` queries (design doc 022), against a
//! brute-force oracle.

use std::collections::BTreeMap;

use icechunk::{
    Repository,
    config::Ic3Config,
    format::{Path, SnapshotId, v3::keys::node_key},
    ic3::{
        index::IndexDefinition,
        query::{QueryExpr, QueryOutput, QueryResult, QueryStrategy},
    },
    new_in_memory_storage,
    repository::VersionInfo,
    session::Session,
};
use icechunk_macros::tokio_test;
use itertools::Itertools as _;
use pretty_assertions::assert_eq;
use rand::{RngExt as _, SeedableRng as _, rngs::StdRng};
use serde_json::{Value, json};

use crate::test_ic3::{create_v3_with, group_meta, json, path};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const COLLECTIONS: u32 = 8;

fn item_path(i: u32) -> Path {
    path(&format!("/c{}/i{i:05}", i % COLLECTIONS))
}

fn indexes() -> [IndexDefinition; 2] {
    let def = |v: Value| serde_json::from_value(v).expect("index definition");
    [
        def(json!({
            "name": "bbox", "value_type": "int64", "index_missing": true,
            "where": {"and": [{"node_type": "group"}, {"path_glob": "/*/*"}]},
            "pipeline": {"selector": {"attr": "/bbox"}, "transforms": [{"xz2": {"levels": 16}}]},
        })),
        def(json!({
            "name": "cloud", "value_type": "int64",
            "where": {"node_type": "group"},
            "pipeline": {"selector": {"attr": "/cloud"}},
        })),
    ]
}

/// Mostly small boxes, some large, some wrapping the antimeridian, some points, a few
/// in the 6-number form; a few items have no box or one that doesn't convert.
fn item_attrs(rng: &mut StdRng) -> Value {
    let cloud = rng.random_range(0..101);
    let bbox = match rng.random_range(0..40) {
        0 => return json!({"cloud": cloud}),
        1 => return json!({"cloud": cloud, "bbox": "nowhere"}),
        2 => return json!({"cloud": cloud, "bbox": null}),
        n => {
            let x = rng.random_range(-180.0..180.0);
            let y = rng.random_range(-85.0..80.0);
            let (w, h) = match n % 6 {
                0 => (rng.random_range(0.0..60.0), rng.random_range(0.0..5.0)),
                1 => (0.0, 0.0),
                _ => (rng.random_range(0.0..3.0), rng.random_range(0.0..3.0)),
            };
            // past 180 wraps: the east edge is below the west one
            let east = if x + w > 180.0 { x + w - 360.0 } else { x + w };
            if n % 11 == 0 {
                json!([x, y, 0.0, east, y + h, 10.0])
            } else {
                json!([x, y, east, y + h])
            }
        }
    };
    json!({"cloud": cloud, "bbox": bbox, "type": "Feature"})
}

/// `[w, s, e, n]` of an item, with the 6-number form reduced.
fn item_box(attrs: &Value) -> Option<[f64; 4]> {
    let n: Vec<f64> = attrs
        .get("bbox")?
        .as_array()?
        .iter()
        .map(|v| v.as_f64())
        .collect::<Option<_>>()?;
    match n.as_slice() {
        &[w, s, e, n] | &[w, s, _, e, n, _] => Some([w, s, e, n]),
        _ => None,
    }
}

/// Closed x intervals of a box: two for a wrapping one.
fn x_intervals([w, _, e, _]: [f64; 4]) -> Vec<(f64, f64)> {
    if w > e { vec![(w, f64::INFINITY), (f64::NEG_INFINITY, e)] } else { vec![(w, e)] }
}

fn boxes_meet(a: [f64; 4], b: [f64; 4]) -> bool {
    a[1] <= b[3]
        && b[1] <= a[3]
        && x_intervals(a).into_iter().any(|(a0, a1)| {
            x_intervals(b).into_iter().any(|(b0, b1)| a0 <= b1 && b0 <= a1)
        })
}

fn intersects(bbox: [f64; 4]) -> QueryExpr {
    QueryExpr::Intersects { index: "bbox".to_string(), bbox: json!(bbox) }
}

fn cloud(lo: i64, hi: i64) -> QueryExpr {
    QueryExpr::Range {
        index: "cloud".to_string(),
        lo: Some(lo.into()),
        hi: Some(hi.into()),
    }
}

fn cloud_eq(v: i64) -> QueryExpr {
    QueryExpr::Eq { index: "cloud".to_string(), value: v.into() }
}

fn matches(e: &QueryExpr, attrs: &Value) -> bool {
    let cloud = || attrs["cloud"].as_i64().expect("a cloud");
    match e {
        QueryExpr::Intersects { bbox, .. } => {
            let q: Vec<f64> = bbox
                .as_array()
                .expect("a bbox")
                .iter()
                .map(|v| v.as_f64().expect("a number"))
                .collect();
            item_box(attrs).is_some_and(|b| boxes_meet(b, [q[0], q[1], q[2], q[3]]))
        }
        // only the bbox index holds missing entries: an item without a box
        QueryExpr::Missing { .. } => item_box(attrs).is_none(),
        QueryExpr::Eq { value, .. } => value.as_i64() == Some(cloud()),
        QueryExpr::Range { lo, hi, .. } => {
            lo.as_ref().is_none_or(|lo| lo.as_i64().expect("an int") <= cloud())
                && hi.as_ref().is_none_or(|hi| cloud() < hi.as_i64().expect("an int"))
        }
        QueryExpr::And(children) => children.iter().all(|c| matches(c, attrs)),
        QueryExpr::Or(children) => children.iter().any(|c| matches(c, attrs)),
    }
}

fn queries() -> Vec<QueryExpr> {
    use QueryExpr::{And, Or};
    let europe = intersects([-10.0, 35.0, 30.0, 60.0]);
    let no_box = QueryExpr::Missing { index: "bbox".to_string() };
    vec![
        // items without a box are missing entries: never candidates of an intersects,
        // and matched by the residual filter next to one
        no_box.clone(),
        Or(vec![europe.clone(), no_box.clone()]),
        And(vec![intersects([-180.0, -90.0, 180.0, 90.0]), no_box.clone()]),
        And(vec![Or(vec![europe.clone(), no_box]), cloud(0, 50)]),
        europe.clone(),
        intersects([-180.0, -90.0, 180.0, 90.0]),
        intersects([0.0, 0.0, 0.0, 0.0]),
        intersects([100.0, -20.0, 100.5, -19.5]),
        intersects([-60.0, -90.0, -59.0, 90.0]),
        // wrapping across the antimeridian
        intersects([170.0, -30.0, -170.0, 30.0]),
        intersects([179.9, -90.0, -179.9, 90.0]),
        // touching the extent's edges
        intersects([180.0, -90.0, 180.0, 90.0]),
        intersects([-180.0, 80.0, -150.0, 90.0]),
        And(vec![europe.clone(), cloud(0, 30)]),
        And(vec![cloud(10, 12), intersects([-120.0, -60.0, 120.0, 60.0])]),
        And(vec![cloud_eq(50), intersects([-180.0, -90.0, 180.0, 90.0])]),
        Or(vec![europe.clone(), cloud_eq(7)]),
        Or(vec![intersects([170.0, -30.0, -170.0, 30.0]), cloud(95, 101)]),
        And(vec![
            Or(vec![europe.clone(), intersects([100.0, 0.0, 140.0, 40.0])]),
            cloud(20, 80),
        ]),
        And(vec![
            intersects([-100.0, -50.0, 50.0, 50.0]),
            intersects([0.0, 0.0, 90.0, 70.0]),
        ]),
        Or(vec![And(vec![europe, cloud(0, 50)]), And(vec![cloud_eq(3), cloud(0, 10)])]),
    ]
}

/// The live items, by number, and the repository.
struct Items {
    repo: Repository,
    live: BTreeMap<u32, Value>,
    rng: StdRng,
    next: u32,
}

impl Items {
    async fn add(&mut self, session: &mut Session, n: u32) -> TestResult {
        for _ in 0..n {
            let attrs = item_attrs(&mut self.rng);
            session.add_group(item_path(self.next), group_meta(&attrs)).await?;
            self.live.insert(self.next, attrs);
            self.next += 1;
        }
        Ok(())
    }

    /// Updates `n` random live items, then deletes `n` others.
    async fn churn(&mut self, session: &mut Session, n: usize) -> TestResult {
        for _ in 0..n {
            let keys: Vec<u32> = self.live.keys().copied().collect();
            let i = keys[self.rng.random_range(0..keys.len())];
            let attrs = item_attrs(&mut self.rng);
            session.update_group(&item_path(i), group_meta(&attrs)).await?;
            self.live.insert(i, attrs);
        }
        for _ in 0..n {
            let keys: Vec<u32> = self.live.keys().copied().collect();
            let i = keys[self.rng.random_range(0..keys.len())];
            session.delete_group(item_path(i)).await?;
            self.live.remove(&i);
        }
        Ok(())
    }

    /// The matching live items in node-key order, with their `zarr.json`.
    fn oracle(&self, e: &QueryExpr) -> Vec<(Path, Value)> {
        self.live
            .iter()
            .filter(|(_, attrs)| matches(e, attrs))
            .map(|(&i, attrs)| (item_path(i), json(&group_meta(attrs))))
            .sorted_by_key(|(p, _)| node_key(p))
            .collect()
    }
}

async fn paths(
    session: &Session,
    e: &QueryExpr,
    limit: Option<u64>,
    after: Option<&Path>,
) -> TestResult<Vec<Path>> {
    match session.query(e, QueryOutput::Paths, limit, after).await? {
        QueryResult::Paths(p) => Ok(p),
        other => Err(format!("paths expected, got {other:?}").into()),
    }
}

/// Every output and strategy, `limit` and `after`, equal the oracle.
async fn check(session: &Session, items: &Items, e: &QueryExpr) -> TestResult {
    let expected = items.oracle(e);
    let expected_paths: Vec<Path> = expected.iter().map(|(p, _)| p.clone()).collect();
    let mut strategies = vec![QueryStrategy::Auto, QueryStrategy::Scan];
    if let QueryExpr::And(children) = e {
        strategies.push(QueryStrategy::Probe { driver: None });
        strategies.extend(
            (0..children.len()).map(|d| QueryStrategy::Probe { driver: Some(d) }),
        );
    }
    for strategy in strategies {
        let got = session.query_with(e, QueryOutput::Paths, None, None, strategy).await?;
        assert_eq!(got, QueryResult::Paths(expected_paths.clone()), "{e:?} {strategy:?}");
    }
    let count = session.query(e, QueryOutput::Count, None, None).await?;
    assert_eq!(count, QueryResult::Count(expected.len() as u64), "{e:?}");
    let QueryResult::Records(records) =
        session.query(e, QueryOutput::Records, None, None).await?
    else {
        panic!("records expected");
    };
    let records: Vec<(Path, Value)> =
        records.into_iter().map(|(p, doc)| (p, json(&doc))).collect();
    assert_eq!(records, expected, "{e:?}");

    // limit after the residual filter
    assert_eq!(
        paths(session, e, Some(5), None).await?,
        expected_paths.iter().take(5).cloned().collect::<Vec<_>>(),
        "{e:?}"
    );
    let QueryResult::Records(first) =
        session.query(e, QueryOutput::Records, Some(3), None).await?
    else {
        panic!("records expected");
    };
    assert_eq!(first.len(), expected.len().min(3));
    // `after` pages through the results; the count starts after it too
    let page = 1 + expected.len() / 4;
    let mut paged = Vec::new();
    let mut last: Option<Path> = None;
    loop {
        let got = paths(session, e, Some(page as u64), last.as_ref()).await?;
        if got.is_empty() {
            break;
        }
        last = got.last().cloned();
        paged.extend(got);
    }
    assert_eq!(paged, expected_paths, "{e:?}");
    if let Some(mid) = expected_paths.get(expected.len() / 2) {
        let count = session.query(e, QueryOutput::Count, None, Some(mid)).await?;
        assert_eq!(
            count,
            QueryResult::Count((expected.len() - expected.len() / 2 - 1) as u64)
        );
    }
    Ok(())
}

/// Items over several commits, the indexes created mid-way, then updates and deletes
/// so index deltas exist: every query equals the oracle.
#[tokio_test]
async fn intersects_matches_brute_force() -> TestResult {
    let storage = new_in_memory_storage().await?;
    let repo = create_v3_with(
        &storage,
        Ic3Config {
            node_leaf_target_bytes: Some(8 << 10),
            index_leaf_target_bytes: Some(2 << 10),
            internal_target_bytes: Some(2 << 10),
            root_budget_bytes: Some(4 << 10),
            ..Ic3Config::default()
        },
    )
    .await?;
    let mut items =
        Items { repo, live: BTreeMap::new(), rng: StdRng::seed_from_u64(22), next: 0 };
    let mut session = items.repo.writable_session("main").await?;
    session.add_group(path("/"), group_meta(&json!({}))).await?;
    for c in 0..COLLECTIONS {
        session
            .add_group(path(&format!("/c{c}")), group_meta(&json!({"cloud": 1000})))
            .await?;
    }
    items.add(&mut session, 1200).await?;
    session.commit("first").execute().await?;

    let mut session = items.repo.writable_session("main").await?;
    items.add(&mut session, 1200).await?;
    for def in indexes() {
        session.create_index(def).await?;
    }
    session.commit("indexes").execute().await?;

    let mut ids: Vec<SnapshotId> = Vec::new();
    for c in 0..3 {
        let mut session = items.repo.writable_session("main").await?;
        items.add(&mut session, 300).await?;
        items.churn(&mut session, 60).await?;
        ids.push(session.commit(format!("churn {c}")).execute().await?);
    }
    let snap = items.repo.asset_manager().fetch_snapshot_v3(&ids[2]).await?;
    assert!(
        (0..snap.data.indexes.len())
            .any(|i| snap.btree(i).is_some_and(|b| !b.deltas.is_empty()))
    );
    assert!(snap.data.nodes.object_count >= 3);

    let session =
        items.repo.readonly_session(&VersionInfo::SnapshotId(ids[2].clone())).await?;
    let mut nonempty = 0;
    for q in queries() {
        check(&session, &items, &q).await?;
        nonempty += usize::from(!items.oracle(&q).is_empty());
    }
    assert!(nonempty >= 14, "{nonempty}");
    // wrapping items are found by queries on either side
    let wrapping =
        items.live.values().filter(|a| item_box(a).is_some_and(|b| b[0] > b[2])).count();
    assert!(wrapping > 5, "{wrapping}");

    // random small queries, some wrapping
    let mut rng = StdRng::seed_from_u64(5);
    for _ in 0..40 {
        let x = rng.random_range(-180.0..180.0);
        let y = rng.random_range(-90.0..80.0);
        let w = rng.random_range(0.0..40.0);
        let e = if x + w > 180.0 { x + w - 360.0 } else { x + w };
        check(&session, &items, &intersects([x, y, e, y + rng.random_range(0.0..10.0)]))
            .await?;
    }

    // codes aren't for users; only xz2 indexes take intersects
    for (bad, msg) in [
        (QueryExpr::Eq { index: "bbox".to_string(), value: 3.into() }, "intersects"),
        (
            QueryExpr::Range { index: "bbox".to_string(), lo: None, hi: Some(3.into()) },
            "intersects",
        ),
        (
            QueryExpr::Intersects {
                index: "cloud".to_string(),
                bbox: json!([0, 0, 1, 1]),
            },
            "xz2",
        ),
        (
            QueryExpr::Intersects {
                index: "bbox".to_string(),
                bbox: json!([0, 1, 1, 0]),
            },
            "bbox",
        ),
        (QueryExpr::Intersects { index: "bbox".to_string(), bbox: json!("x") }, "bbox"),
    ] {
        let err = session.query(&bad, QueryOutput::Count, None, None).await.unwrap_err();
        assert!(err.to_string().contains(msg), "{err}");
    }
    // an older snapshot answers from its own records
    let older =
        items.repo.readonly_session(&VersionInfo::SnapshotId(ids[0].clone())).await?;
    let all = intersects([-180.0, -90.0, 180.0, 90.0]);
    let QueryResult::Count(n) = older.query(&all, QueryOutput::Count, None, None).await?
    else {
        panic!("a count");
    };
    let QueryResult::Count(now) =
        session.query(&all, QueryOutput::Count, None, None).await?
    else {
        panic!("a count");
    };
    assert_ne!(n, now);
    Ok(())
}
