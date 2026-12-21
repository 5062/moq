use moq_relay::{Config, Relay};

#[cfg(feature = "jemalloc")]
#[global_allocator]
static ALLOC: moq_native::jemalloc::tikv_jemallocator::Jemalloc = moq_native::jemalloc::tikv_jemallocator::Jemalloc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
	// TODO: It would be nice to remove this and rely on feature flags only.
	// However, some dependency is pulling in `ring` and I don't know why, so meh for now.
	// A provider installed before main, like the Quinn fork's DOCA sealer, stays.
	let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

	// The whole startup sequence lives in `Relay::load` rather than here, so an
	// embedder gets it by calling one function instead of copying this file.
	Relay::load(Config::load()?).await?.run().await
}
