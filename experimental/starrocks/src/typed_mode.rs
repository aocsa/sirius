//! Typed mode: a query's fragments run as typed plans of the engine's plan API, as the FE stated
//! them, instead of as Substrait.
//!
//! The translation to typed plans (`test/cpp/starrocks/stages_from_fragments.py`) needs every
//! fragment of a query, and a CN gets only its own. So the CNs of one machine share a folder,
//! `--typed-plans`, and each query has a folder under it:
//!
//! ```text
//! <query id>/cn<worker>/fragment-NNNN.txt   each fragment the worker got, as
//!                                           SIRIUS_CN_DUMP_FRAGMENTS writes it
//! <query id>/cn<worker>.complete            the worker has got every fragment the FE sends it
//! <query id>/translate.lock                 taken by the one CN that translates
//! <query id>/stages/                        the stage folder the translation wrote
//! <query id>/translate.done                 the translation's milliseconds
//! <query id>/translate.failed               or why it failed
//! ```
//!
//! A CN records each fragment and answers the FE at once. When every CN has its fragments, one
//! of them runs `--typed-translate`'s program on the query folder, which writes `stages/`, and
//! each then runs its own stages of that folder as one execution in the engine.
//!
//! This works on one machine only, since the folder is shared, and only for a query of which
//! every CN gets a fragment: a CN that gets none never marks the query complete, and the others
//! fail it after ten seconds. The translation's time is part of
//! every query's. Query folders are left in place.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use starrocks_thrift::internal_service::TExecPlanFragmentParams;

use crate::result_store::FragmentInstanceId;

/// How often a CN looks for the other CNs' markers.
const POLL: Duration = Duration::from_millis(5);

/// How long a CN that has its fragments of a query waits for the other CNs to have theirs. The
/// FE sends a query's fragments to every CN in one go, so a CN that has none by then gets none.
const PEERS_WAIT: Duration = Duration::from_secs(10);

/// What a CN in typed mode keeps.
#[derive(Debug)]
pub(crate) struct TypedMode {
    /// The folder the CNs of the machine share.
    root: PathBuf,
    /// The program that writes `<query folder>/stages` from the fragments recorded there.
    translate: PathBuf,
    /// The queries of which this CN has not yet got every fragment.
    recording: Mutex<HashMap<FragmentInstanceId, Recording>>,
}

#[derive(Debug, Default)]
struct Recording {
    fragments: u32,
    /// The instance whose rows the FE fetches, once this CN has got it.
    result: Option<FragmentInstanceId>,
}

/// A query this CN has every fragment of.
#[derive(Debug)]
pub(crate) struct Recorded {
    /// The instance whose rows the FE fetches from this CN, if it got that fragment.
    pub(crate) result: Option<FragmentInstanceId>,
}

impl TypedMode {
    pub(crate) fn new(root: PathBuf, translate: PathBuf) -> Self {
        Self {
            root,
            translate,
            recording: Mutex::default(),
        }
    }

    /// The engine's name for the execution of `query`, the same on every CN.
    pub(crate) fn execution_id(query: FragmentInstanceId) -> String {
        format!("starrocks query {query}")
    }

    fn query_dir(&self, query: FragmentInstanceId) -> PathBuf {
        self.root.join(query.to_string())
    }

    /// Records fragment `params` of `query`, one of the `expected` the FE sends worker `worker`,
    /// and marks the query complete on this worker with the last of them. `result`: the
    /// fragment's instance, when the FE fetches its rows.
    pub(crate) fn record(
        &self,
        query: FragmentInstanceId,
        worker: u32,
        expected: u32,
        params: &TExecPlanFragmentParams,
        result: Option<FragmentInstanceId>,
    ) -> Result<Option<Recorded>, String> {
        let dir = self.query_dir(query);
        let fragments = dir.join(format!("cn{worker}"));
        // Held while the fragment is written: the worker is complete only once every fragment
        // is on disk.
        let mut recording = self
            .recording
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let entry = recording.entry(query).or_default();
        std::fs::create_dir_all(&fragments)
            .map_err(|err| format!("typed mode: cannot create {}: {err}", fragments.display()))?;
        let file = fragments.join(format!("fragment-{:04}.txt", entry.fragments));
        std::fs::write(&file, format!("{params:#?}"))
            .map_err(|err| format!("typed mode: cannot write {}: {err}", file.display()))?;
        entry.fragments += 1;
        entry.result = entry.result.or(result);
        if entry.fragments < expected {
            return Ok(None);
        }
        let result = entry.result;
        recording.remove(&query);
        let marker = dir.join(format!("cn{worker}.complete"));
        std::fs::write(&marker, "")
            .map_err(|err| format!("typed mode: cannot write {}: {err}", marker.display()))?;
        Ok(Some(Recorded { result }))
    }

    /// `query` ended on this CN before it had every fragment: nothing more is recorded for it.
    pub(crate) fn forget(&self, query: FragmentInstanceId) {
        self.recording
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&query);
    }

    /// The stage folder of `query`, once every one of the `workers` CNs has its fragments and
    /// one CN has translated them. Waits at most `PEERS_WAIT` for the other CNs' fragments and
    /// `limit` for the translation.
    pub(crate) fn stages(
        &self,
        query: FragmentInstanceId,
        workers: usize,
        limit: Duration,
    ) -> Result<PathBuf, String> {
        let dir = self.query_dir(query);
        let started = Instant::now();
        let peers_wait = limit.min(PEERS_WAIT);
        let wait = |limit: Duration, what: &dyn Fn() -> Option<String>| loop {
            if let Some(missing) = what() {
                if started.elapsed() >= limit {
                    return Err(missing);
                }
                std::thread::sleep(POLL);
            } else {
                return Ok(());
            }
        };
        wait(peers_wait, &|| {
            (0..workers)
                .find(|worker| !dir.join(format!("cn{worker}.complete")).exists())
                .map(|worker| {
                    format!(
                        "typed mode: CN {worker} did not get its fragments of query {query} \
                         within {} s; typed mode runs only a query of which every CN gets a \
                         fragment",
                        peers_wait.as_secs()
                    )
                })
        })?;

        let (done, failed) = (dir.join("translate.done"), dir.join("translate.failed"));
        // The first CN to make the lock file translates; it is never removed.
        let lock = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(dir.join("translate.lock"));
        match lock {
            Ok(_) => {
                let began = Instant::now();
                match self.translate(&dir) {
                    Ok(()) => write_marker(&done, &began.elapsed().as_millis().to_string())?,
                    Err(err) => write_marker(&failed, &err)?,
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => wait(limit, &|| {
                (!done.exists() && !failed.exists()).then(|| {
                    format!(
                        "typed mode: the translation of query {query} did not finish within {} s",
                        limit.as_secs()
                    )
                })
            })?,
            Err(err) => {
                return Err(format!(
                    "typed mode: cannot lock the translation of query {query}: {err}"
                ));
            }
        }
        if failed.exists() {
            let why = std::fs::read_to_string(&failed).unwrap_or_default();
            return Err(format!(
                "typed mode: the translation of query {query} failed: {why}"
            ));
        }
        Ok(dir.join("stages"))
    }

    /// Runs the translator on `dir`. A failure is the last line it wrote to standard error.
    fn translate(&self, dir: &Path) -> Result<(), String> {
        let output = Command::new(&self.translate)
            .arg(dir)
            .output()
            .map_err(|err| format!("cannot run {}: {err}", self.translate.display()))?;
        if output.status.success() && dir.join("stages/query.json").exists() {
            return Ok(());
        }
        let stderr = String::from_utf8_lossy(&output.stderr);
        let last = stderr.lines().rev().find(|line| !line.trim().is_empty());
        Err(match last {
            Some(line) => line.trim().to_string(),
            None => format!(
                "{} wrote no stage folder ({})",
                self.translate.display(),
                output.status
            ),
        })
    }
}

/// Writes `text` to `path` so that the file never exists without it.
fn write_marker(path: &Path, text: &str) -> Result<(), String> {
    let partial = path.with_extension("partial");
    std::fs::write(&partial, text)
        .and_then(|()| std::fs::rename(&partial, path))
        .map_err(|err| format!("typed mode: cannot write {}: {err}", path.display()))
}
