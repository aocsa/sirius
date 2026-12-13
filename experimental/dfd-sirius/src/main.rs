use anyhow::{Result, ensure};
use dfd_sirius::{cohort, pb, planner, server};
mod bench;

#[tokio::main(worker_threads = 4)]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    if let [_, flag, generation, rank, config, endpoint] = args.as_slice()
        && flag == "__rank"
    {
        ensure!(
            std::env::var("CUDA_VISIBLE_DEVICES")?
                == dfd_sirius::devices()?
                    .get(rank.parse::<usize>()?)
                    .ok_or_else(|| anyhow::anyhow!("invalid rank"))?
                    .to_string(),
            "GPU pin mismatch"
        );
        return server::serve(
            pb::Identity {
                generation: generation.parse()?,
                rank: rank.parse()?,
            },
            config.into(),
            endpoint,
        )
        .await;
    }
    bench::run().await
}
