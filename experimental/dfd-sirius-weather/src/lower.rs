use crate::extract::Stages;
use datafusion::common::{DataFusionError, Result};
use std::io::{self, Write};

// WCT1 contracts: hash(key 0, count_star state at 1), then single (final rows).
// The index of a destination in targets is its Sirius partition, not a DF bucket.
#[derive(Clone)]
struct Edge {
    id: usize,
    senders: usize,
    targets: Vec<usize>,
}

fn validate(hash: &Edge, gather: &Edge, world: usize) -> Result<()> {
    if world != 4
        || hash.senders != world
        || hash.targets.is_empty()
        || hash.targets.len() > world
        || hash.targets.iter().copied().ne(0..hash.targets.len())
        || gather.senders != hash.targets.len()
        || gather.targets != [0]
        || hash.id == gather.id
        || [hash.id, gather.id]
            .iter()
            .any(|&n| n >= 1 << 20 || n == 1000)
    {
        return Err(DataFusionError::Plan("invalid hash/gather contract".into()));
    }
    Ok(())
}

pub(crate) fn word(buf: &mut Vec<u8>, value: usize) -> Result<()> {
    let value =
        u32::try_from(value).map_err(|_| DataFusionError::Plan("frame size overflow".into()))?;
    buf.extend(value.to_le_bytes());
    Ok(())
}
pub(crate) fn text(buf: &mut Vec<u8>, s: &str) -> Result<()> {
    word(buf, s.len())?;
    buf.extend(s.as_bytes());
    Ok(())
}

/// A stack program per rank. Each exchange consumes a producer node and
/// replaces it with a matching source, using one common edge definition.
pub(crate) struct Graph {
    pub frames: [Vec<u8>; 4],
    next: usize,
}

impl Graph {
    pub fn new(id: &str) -> Result<Self> {
        let mut header = b"TPA2".to_vec();
        text(&mut header, id)?;
        let mut frames = std::array::from_fn(|_| header.clone());
        for (rank, f) in frames.iter_mut().enumerate() {
            word(f, rank)?;
        }
        Ok(Self { frames, next: 1 })
    }
    pub fn emit(&mut self, bytes: &[u8]) {
        for f in &mut self.frames {
            f.extend(bytes);
        }
    }
    pub fn exchange(&mut self, scheme: u8, keys: &[usize]) -> Result<()> {
        let valid = match scheme {
            b'H' => !keys.is_empty(),
            b'B' | b'G' => keys.is_empty(),
            _ => false,
        };
        if !valid || self.next >= 1000 {
            return Err(DataFusionError::Plan("invalid join exchange".into()));
        }
        let mut op = vec![b'X', scheme];
        word(&mut op, self.next)?;
        word(&mut op, keys.len())?;
        for &i in keys {
            word(&mut op, i)?;
        }
        eprintln!(
            "edge={} scheme={} keys={keys:?} senders=4 partitions={}",
            self.next,
            scheme as char,
            if scheme == b'G' { 1 } else { 4 }
        );
        self.next += 1;
        self.emit(&op);
        Ok(())
    }
    pub fn write(self) -> Result<()> {
        let mut all = vec![];
        for frame in self.frames {
            if frame.len() > 1 << 20 {
                return Err(DataFusionError::Plan("rank program exceeds 1 MiB".into()));
            }
            word(&mut all, frame.len())?;
            all.extend(frame);
        }
        io::stdout().lock().write_all(&all)?;
        Ok(())
    }
}

#[test]
fn reject_invalid_join_edges_before_dispatch() {
    let mut graph = Graph::new("test").unwrap();
    for (scheme, keys) in [
        (b'H', vec![]),
        (b'G', vec![0]),
        (b'B', vec![1]),
        (b'?', vec![]),
    ] {
        assert!(graph.exchange(scheme, &keys).is_err());
    }
    assert_eq!(graph.next, 1);
    graph.exchange(b'H', &[0, 1]).unwrap();
    graph.exchange(b'G', &[]).unwrap();
    assert_eq!(graph.next, 3);
}

pub fn dispatch(stages: Stages) -> Result<()> {
    let world = stages.inputs.len();
    let hash = Edge {
        id: stages.hash_id,
        senders: world,
        targets: (0..stages.merges).collect(),
    };
    let gather = Edge {
        id: stages.gather_id,
        senders: stages.merges,
        targets: vec![0],
    };
    validate(&hash, &gather, world)?;
    eprintln!(
        "query={} stages={world} -> {} -> 1 output={:?}",
        stages.query, stages.merges, stages.output
    );
    let mut frames = vec![];
    for (rank, splits) in stages.inputs.iter().enumerate() {
        let mut frame = b"WCT1".to_vec();
        text(&mut frame, &stages.query)?;
        word(&mut frame, rank)?;
        for name in &stages.output {
            text(&mut frame, name)?;
        }
        for edge in [&hash, &gather] {
            for value in [edge.id, edge.senders, edge.targets.len()] {
                word(&mut frame, value)?;
            }
            for &destination in &edge.targets {
                word(&mut frame, destination)?;
            }
        }
        // Explicit instructions, in upstream-to-downstream order.
        frame.push(b'S');
        word(&mut frame, splits.len())?;
        for s in splits {
            text(&mut frame, &s.path)?;
            frame.extend(s.start.to_le_bytes());
            frame.extend((s.end - s.start).to_le_bytes());
        }
        for (op, edge) in [(b'M', &hash), (b'O', &gather)] {
            if let Some(partition) = edge.targets.iter().position(|&r| r == rank) {
                frame.push(op);
                word(&mut frame, partition)?;
            }
        }
        eprintln!(
            "rank {rank} scan_splits={} merge={} output={}",
            splits.len(),
            hash.targets.contains(&rank),
            gather.targets.contains(&rank)
        );
        word(&mut frames, frame.len())?;
        frames.extend(frame);
    }
    io::stdout().lock().write_all(&frames)?;
    Ok(())
}

#[test]
fn invalid_contracts() {
    let hash = Edge {
        id: 1,
        senders: 4,
        targets: vec![0, 1],
    };
    let gather = Edge {
        id: 2,
        senders: 2,
        targets: vec![0],
    };
    validate(&hash, &gather, 4).unwrap();
    assert!(
        validate(
            &hash,
            &Edge {
                senders: 4,
                ..gather.clone()
            },
            4
        )
        .is_err()
    );
    assert!(
        validate(
            &Edge {
                targets: vec![1, 1],
                ..hash.clone()
            },
            &gather,
            4
        )
        .is_err()
    );
    assert!(validate(&hash, &Edge { id: 1, ..gather }, 4).is_err());
}
