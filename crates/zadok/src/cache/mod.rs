//! VRL script compilation cache.
//!
//! key = first 16 bytes of blake3(source) → Arc<CompiledScript>, LRU eviction.

use std::num::NonZeroUsize;
use std::sync::Arc;

use lru::LruCache;
use tokio::sync::Mutex;

use crate::error::AppError;
use crate::pipeline::CompiledScript;

pub struct ScriptCache {
    cache: Mutex<LruCache<[u8; 16], Arc<CompiledScript>>>,
}

impl ScriptCache {
    pub fn new(max_entries: usize) -> Self {
        Self {
            cache: Mutex::new(LruCache::new(
                NonZeroUsize::new(max_entries.max(1)).unwrap(),
            )),
        }
    }

    /// Get or compile. Returns an Arc clone if already cached.
    pub async fn get_or_compile(&self, source: &str) -> Result<Arc<CompiledScript>, AppError> {
        let hash = blake3::hash(source.as_bytes());
        let key: [u8; 16] = hash.as_bytes()[..16].try_into().unwrap();

        // Fast path
        {
            let mut guard = self.cache.lock().await;
            if let Some(cached) = guard.get(&key) {
                return Ok(Arc::clone(cached));
            }
        }

        // Slow path: compile outside the lock
        let compiled = Arc::new(CompiledScript::compile(source)?);

        {
            let mut guard = self.cache.lock().await;
            guard.put(key, Arc::clone(&compiled));
        }

        Ok(compiled)
    }
}

impl Default for ScriptCache {
    fn default() -> Self {
        Self::new(512)
    }
}
