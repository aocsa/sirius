pub mod pb {
    tonic::include_proto!("sirius.worker.v1");
}

pub mod cohort;
pub mod compile;
pub mod planner;
pub mod server;

pub const VERSION: u32 = 1;
pub const WORLD: usize = 4;
pub const MAX_MESSAGE: usize = 1024 * 1024;
pub const MAX_RESULT: usize = 64 * 1024 * 1024;

/// Physical CUDA ordinals in logical rank order, shared by parent and children.
pub fn devices() -> anyhow::Result<[u32; WORLD]> {
    match std::env::var("DFD_GPUS") {
        Ok(value) => parse_devices(&value),
        Err(std::env::VarError::NotPresent) => Ok([0, 1, 2, 3]),
        Err(e) => Err(e.into()),
    }
}

fn parse_devices(value: &str) -> anyhow::Result<[u32; WORLD]> {
    let ids = value
        .split(',')
        .map(str::parse)
        .collect::<Result<Vec<u32>, _>>()?;
    anyhow::ensure!(
        ids.len() == WORLD && ids.iter().enumerate().all(|(i, id)| !ids[..i].contains(id)),
        "DFD_GPUS must contain four distinct GPU ordinals"
    );
    Ok(ids.try_into().expect("checked rank count"))
}

#[test]
fn mapping_preserves_logical_rank_order() {
    assert_eq!(parse_devices("4,5,0,1").unwrap(), [4, 5, 0, 1]);
    for bad in ["0,1,1,4", "0,1,2", "0,1,2,3,4", "0,-1,2,3"] {
        assert!(parse_devices(bad).is_err());
    }
}
