//! Prints the plan of stages of every query found in recorded fragment instances.
//!
//! ```text
//! cargo run -p starrocks-plan-translator --example stage_view -- <file or directory>...
//! ```
//!
//! Each argument is a `TExecPlanFragmentParams` in the thrift binary protocol, or a directory
//! searched for `*.bin` files of them: the translator's fixtures, or what the CNs of a cluster
//! wrote under `SIRIUS_CN_DUMP_FRAGMENTS`. The instances are grouped by query id, and each
//! query prints as `== query <id>` followed by its plan, or by how its instances disagree about
//! an exchange. Exits 1 if any query's instances disagree.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use starrocks_plan_translator::stage_plan::StagePlan;
use starrocks_thrift::internal_service::TExecPlanFragmentParams;
use thrift::protocol::{TBinaryInputProtocol, TSerializable};

fn recorded_files(path: &Path, files: &mut Vec<PathBuf>) -> std::io::Result<()> {
    if !path.is_dir() {
        files.push(path.to_path_buf());
        return Ok(());
    }
    for entry in std::fs::read_dir(path)? {
        let entry = entry?.path();
        if entry.is_dir() {
            recorded_files(&entry, files)?;
        } else if entry
            .extension()
            .is_some_and(|extension| extension == "bin")
        {
            files.push(entry);
        }
    }
    Ok(())
}

fn main() -> ExitCode {
    let mut files = Vec::new();
    for argument in std::env::args_os().skip(1) {
        if let Err(err) = recorded_files(Path::new(&argument), &mut files) {
            eprintln!("{}: {err}", Path::new(&argument).display());
            return ExitCode::from(2);
        }
    }
    files.sort();

    let mut queries: BTreeMap<(i64, i64), Vec<TExecPlanFragmentParams>> = BTreeMap::new();
    for file in &files {
        let instance = std::fs::read(file)
            .map_err(|err| err.to_string())
            .and_then(|bytes| {
                let mut protocol = TBinaryInputProtocol::new(bytes.as_slice(), true);
                TExecPlanFragmentParams::read_from_in_protocol(&mut protocol)
                    .map_err(|err| err.to_string())
            });
        match instance {
            Ok(instance) => {
                let query = instance.params.as_ref().map(|exec| &exec.query_id);
                let query = query.map_or((0, 0), |id| (id.hi, id.lo));
                queries.entry(query).or_default().push(instance);
            }
            Err(err) => {
                eprintln!("{}: {err}", file.display());
                return ExitCode::from(2);
            }
        }
    }

    let mut disagree = false;
    for ((hi, lo), instances) in &queries {
        println!("== query {hi:016x}-{lo:016x}");
        match StagePlan::from_instances(instances) {
            Ok(plan) => print!("{}", plan.describe()),
            Err(err) => {
                disagree = true;
                println!("error: {err}");
            }
        }
    }
    if disagree {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}
