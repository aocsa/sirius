// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use arrow_array::RecordBatch;
use arrow_cast::display::array_value_to_string;
use clap::{Args, ValueEnum};
use serde::Serialize;
use serde_json::{Value, json};

#[derive(Args)]
pub(super) struct Paths {
    /// Directory of weather Parquet files.
    #[arg(long, env = "DFD_WEATHER")]
    weather: Option<PathBuf>,
    /// Directory containing lineitem/, q1.sql and q6.sql.
    #[arg(long, env = "DFD_SF1")]
    sf1: Option<PathBuf>,
    /// Directory containing q1-duckdb.json and q6-duckdb.json.
    #[arg(long, env = "DFD_SF1_REFS")]
    sf1_refs: Option<PathBuf>,
    /// Parent of the sf10/, sf100/ and/or sf1000/ TPC-H directories.
    #[arg(long, env = "DFD_TPCH")]
    tpch: Option<PathBuf>,
    /// Parent of sf{10,100,1000}/qN.{sql,json} DuckDB references.
    #[arg(long, env = "DFD_JOIN_REFS")]
    join_refs: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(super) enum Case {
    Weather,
    Q1,
    Q6,
    Q3,
    Q5,
    Q12,
    Q12Filter,
    Q12Sf100,
    Q12Sf100Filter,
}

#[derive(Serialize)]
pub(super) struct Input {
    pub case: Case,
    pub root: PathBuf,
    pub dataset: &'static str,
    scale: Option<u32>,
    pub filter: bool,
    pub build_rows: u64,
    sql_file: Option<PathBuf>,
    reference: Option<PathBuf>,
    #[serde(skip)]
    expected: Vec<Vec<Value>>,
}

impl Case {
    pub fn load(self, paths: &Paths, matrix: bool) -> Result<Input> {
        use Case::*;
        let (dataset, scale, number, width) = match self {
            Weather => ("weather", None, 0, 2),
            Q1 => ("lineitem", Some(1), 1, 10),
            Q6 => ("lineitem", Some(1), 6, 1),
            Q3 => ("joins", Some(10), 3, 4),
            Q5 => ("joins", Some(10), 5, 2),
            Q12 | Q12Filter => ("q12", Some(10), 12, 3),
            Q12Sf100 | Q12Sf100Filter => ("q12", Some(100), 12, 3),
        };
        let scale = if matrix {
            ensure!(
                matches!(self, Q1 | Q6 | Q3 | Q5 | Q12 | Q12Filter),
                "not an SF1000 matrix case"
            );
            Some(1000)
        } else {
            scale
        };
        let (root, sql_file, reference) = match scale {
            None => (
                paths.weather.clone().context("provide --weather")?,
                None,
                None,
            ),
            Some(1) => {
                let data = paths.sf1.as_ref().context("provide --sf1")?;
                let refs = paths.sf1_refs.as_ref().context("provide --sf1-refs")?;
                (
                    data.join("lineitem"),
                    Some(data.join(format!("q{number}.sql"))),
                    Some(refs.join(format!("q{number}-duckdb.json"))),
                )
            }
            Some(sf) => {
                let dir = format!("sf{sf}");
                let data = paths.tpch.as_ref().context("provide --tpch")?;
                let refs = paths
                    .join_refs
                    .as_ref()
                    .context("provide --join-refs")?
                    .join(&dir);
                let root = data.join(dir);
                (
                    if dataset == "lineitem" {
                        root.join("lineitem")
                    } else {
                        root
                    },
                    Some(refs.join(format!("q{number}.sql"))),
                    Some(refs.join(format!("q{number}.json"))),
                )
            }
        };
        ensure!(root.is_dir(), "missing dataset {}", root.display());
        if let Some(path) = &sql_file {
            ensure!(path.is_file(), "missing SQL {}", path.display());
        }
        let expected: Vec<Vec<Value>> = match &reference {
            Some(path) => serde_json::from_str(&read(path)?)
                .with_context(|| format!("invalid DuckDB reference {}", path.display()))?,
            None => {
                serde_json::from_value(json!([["No", 250000], ["Yes", 130000], [null, 20000]]))?
            }
        };
        ensure!(
            !expected.is_empty() && expected.iter().all(|r| r.len() == width),
            "empty or malformed {self:?} reference"
        );
        // TPC-H l_orderkey references one order; the two priority counts
        // partition every qualifying build row. No extra timed sizing scan.
        let mut build_rows = 0_u64;
        if dataset == "q12" {
            for count in expected.iter().flat_map(|row| &row[1..]) {
                build_rows = build_rows
                    .checked_add(count.as_u64().context("invalid Q12 count")?)
                    .context("Q12 row count overflow")?;
            }
            ensure!(build_rows > 0, "missing Q12 build rows");
        }
        Ok(Input {
            case: self,
            root,
            dataset,
            scale,
            sql_file,
            reference,
            expected,
            build_rows,
            filter: matches!(self, Q12Filter | Q12Sf100Filter),
        })
    }
}

fn read(path: &Path) -> Result<String> {
    fs::read_to_string(path).with_context(|| format!("read {}", path.display()))
}

impl Input {
    pub fn sql(&self) -> Result<String> {
        match &self.sql_file {
            Some(path) => read(path),
            None => Ok("SELECT RainToday, count(*) FROM weather GROUP BY RainToday".into()),
        }
    }

    pub fn verify(&self, batches: &[RecordBatch]) -> Result<usize> {
        let mut rows = Vec::new();
        for batch in batches {
            ensure!(
                batch.num_columns() == self.expected[0].len(),
                "wrong column count"
            );
            for i in 0..batch.num_rows() {
                let mut row = Vec::new();
                for col in batch.columns() {
                    row.push(
                        (!col.is_null(i))
                            .then(|| array_value_to_string(col, i))
                            .transpose()?,
                    );
                }
                rows.push(row);
            }
        }
        compare(self.case, &self.expected, &rows)?;
        Ok(rows.len())
    }
}

fn matches_value(text: Option<&str>, expected: &Value) -> bool {
    let Some(text) = text else {
        return expected.is_null();
    };
    match expected {
        Value::String(s) => text == s,
        Value::Number(n) if n.is_f64() => {
            let y = n.as_f64().unwrap();
            text.parse::<f64>().is_ok_and(|x| {
                x.is_finite() && (x - y).abs() <= 1e-9 * x.abs().max(y.abs()).max(1.0)
            })
        }
        Value::Number(n) => text == n.to_string(),
        _ => false,
    }
}

// Q3 references include all SQL ties at the LIMIT boundary. Like the
// DuckDB checker, allow permutation only within *exact* reference ties.
fn compare(case: Case, expected: &[Vec<Value>], actual: &[Vec<Option<String>>]) -> Result<()> {
    let count = if case == Case::Q3 {
        expected.len().min(10)
    } else {
        expected.len()
    };
    ensure!(
        actual.len() == count,
        "expected {count} rows, got {}",
        actual.len()
    );
    let mut used = vec![false; expected.len()];
    for (i, row) in actual.iter().enumerate() {
        let ranked = &expected[i];
        let candidate = expected.iter().enumerate().position(|(j, r)| {
            let eligible = match case {
                Case::Weather => true,
                Case::Q3 => r[1..3] == ranked[1..3],
                Case::Q5 => r[1] == ranked[1],
                _ => i == j,
            };
            !used[j]
                && eligible
                && row.len() == r.len()
                && row
                    .iter()
                    .zip(r)
                    .all(|(v, e)| matches_value(v.as_deref(), e))
        });
        let j = candidate.with_context(|| {
            format!(
                "{case:?} row {}: expected {ranked:?} or unused SQL tie, got {row:?}",
                i + 1
            )
        })?;
        used[j] = true;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn floats_only_use_duckdb_tolerance() {
        assert!(matches_value(Some("1000000000.5"), &json!(1e9)));
        assert!(matches_value(Some("-0.0000000009"), &json!(0.0)));
        assert!(!matches_value(Some("1000000001"), &json!(1000000000)));
        assert!(!matches_value(Some("inf"), &json!(1.0)));
        assert!(!matches_value(Some("NULL"), &Value::Null));
    }

    #[test]
    fn q3_cutoff_does_not_allow_duplicates_or_near_ties() {
        let mut expected: Vec<_> = (1..=11)
            .map(|id| vec![json!(id), json!(5.0), json!("1995-01-01"), json!(0)])
            .collect();
        let mut rows: Vec<_> = (2..=11)
            .map(|id| {
                vec![
                    Some(id.to_string()),
                    Some("5".into()),
                    Some("1995-01-01".into()),
                    Some("0".into()),
                ]
            })
            .collect();
        compare(Case::Q3, &expected, &rows).unwrap();
        expected[10][1] = json!(4.999999999);
        assert!(compare(Case::Q3, &expected, &rows).is_err());
        rows[9] = rows[0].clone();
        assert!(compare(Case::Q3, &expected, &rows).is_err());
    }
}
