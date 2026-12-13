// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
use super::extract::task_splits;
use crate::{
    WORLD,
    pb::{operator::Kind, term::Value, *},
};
use datafusion::{
    arrow::datatypes::DataType,
    common::{DataFusionError, Result},
    physical_plan::{
        ExecutionPlan, PhysicalExpr, expressions::Column,
        sorts::sort_preserving_merge::SortPreservingMergeExec,
    },
};
use std::{path::Path, sync::Arc};

pub(super) type Node = Arc<dyn ExecutionPlan>;

pub(super) fn err(reason: impl Into<String>) -> DataFusionError {
    DataFusionError::Plan(reason.into())
}

pub(super) fn col(e: &Arc<dyn PhysicalExpr>) -> Result<usize> {
    e.downcast_ref::<Column>()
        .map(Column::index)
        .ok_or_else(|| err("expected column"))
}

pub(super) fn dtype(ty: &DataType) -> Result<Type> {
    Ok(match ty {
        DataType::Int64 => Type::Int64,
        DataType::Int32 => Type::Int32,
        DataType::Float64 => Type::Double,
        DataType::Utf8 | DataType::Utf8View => Type::String,
        DataType::Date32 => Type::Date32,
        _ => return Err(err(format!("unsupported column type {ty}"))),
    })
}

pub(super) fn slots(width: usize) -> Vec<Expr> {
    (0..width)
        .map(|i| Expr {
            terms: vec![Term {
                value: Some(Value::Column(i as u32)),
            }],
        })
        .collect()
}

pub(super) fn named(name: impl Into<String>, expr: Expr) -> Named {
    Named {
        name: name.into(),
        expr: Some(expr),
    }
}

pub(super) fn sort(head: &SortPreservingMergeExec) -> Result<Sort> {
    let keys = head
        .expr()
        .iter()
        .map(|k| {
            Ok(Key {
                column: col(&k.expr)? as u32,
                descending: k.options.descending,
                nulls_first: k.options.nulls_first,
            })
        })
        .collect::<Result<_>>()?;
    Ok(Sort {
        keys,
        limit: head.fetch().unwrap_or(0) as u32,
    })
}

/// Every exchange consumes one stack entry on each sender and replaces it
/// only on receiving ranks. All supported placements use the first N ranks.
pub(super) struct Graph {
    programs: Vec<Program>,
    width: usize,
    next_edge: u32,
}

impl Graph {
    pub fn new() -> Self {
        Self {
            programs: vec![Program::default(); WORLD],
            width: WORLD,
            next_edge: 1,
        }
    }

    pub fn scan(&mut self, leaf: &Node, root: &Path, table: &str) -> Result<()> {
        let inputs = task_splits(leaf, root, self.width, table == "weather")?;
        let fields = leaf
            .schema()
            .fields()
            .iter()
            .map(|f| {
                Ok(Field {
                    name: f.name().clone(),
                    dtype: dtype(f.data_type())? as i32,
                    nullable: f.is_nullable(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        for (program, splits) in self.programs.iter_mut().zip(inputs) {
            program.ops.push(Operator {
                kind: Some(Kind::Scan(Scan {
                    table: table.into(),
                    fields: fields.clone(),
                    splits,
                })),
            });
        }
        Ok(())
    }

    pub fn emit(&mut self, kind: Kind) {
        for program in &mut self.programs[..self.width] {
            program.ops.push(Operator {
                kind: Some(kind.clone()),
            });
        }
    }

    pub fn exchange(
        &mut self,
        scheme: Scheme,
        keys: &[u32],
        width: usize,
        states: &[Measure],
    ) -> Result<()> {
        let valid = match scheme {
            Scheme::Hash => !keys.is_empty(),
            Scheme::Broadcast => keys.is_empty() && width == self.width && states.is_empty(),
            Scheme::Gather => keys.is_empty() && width == 1,
            Scheme::None => false,
        };
        if !valid || !(1..=self.width).contains(&width) || self.next_edge >= 1000 {
            return Err(err("unsupported exchange placement"));
        }
        self.emit(Kind::Exchange(Exchange {
            edge: self.next_edge,
            scheme: scheme as i32,
            keys: keys.to_vec(),
            senders: self.width as u32,
            ranks: (0..width as u32).collect(),
            states: states.to_vec(),
        }));
        self.next_edge += 1;
        self.width = width;
        Ok(())
    }

    pub fn gather(&mut self) -> Result<()> {
        self.exchange(Scheme::Gather, &[], 1, &[])
    }

    pub fn aggregate(
        &mut self,
        groups: usize,
        measures: Vec<Measure>,
        merges: usize,
    ) -> Result<()> {
        let groups: Vec<_> = (0..groups as u32).collect();
        let scheme = if groups.is_empty() {
            Scheme::Gather
        } else {
            Scheme::Hash
        };
        self.emit(Kind::Aggregate(Aggregate {
            groups: groups.clone(),
            measures: measures.clone(),
            phase: Phase::Partial as i32,
        }));
        self.exchange(scheme, &groups, merges, &measures)?;
        let mut measures = measures;
        let mut state = groups.len() as u32;
        for m in &mut measures {
            // AVG carries sum and count, not the local average.
            m.input = state;
            state += if m.function == Function::Avg as i32 {
                2
            } else {
                1
            };
        }
        self.emit(Kind::Aggregate(Aggregate {
            groups,
            measures,
            phase: Phase::Final as i32,
        }));
        Ok(())
    }

    pub fn finish(mut self) -> Result<Vec<Program>> {
        if self.width != 1 {
            return Err(err("result must be owned by rank zero"));
        }
        self.emit(Kind::Output("result".into()));
        Ok(self.programs)
    }
}
