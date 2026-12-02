pub(crate) mod arena;
pub(crate) mod gap;
pub(crate) use arena::ForkArena;
pub use arena::HeaderHash;

#[cfg(test)]
mod tests;
