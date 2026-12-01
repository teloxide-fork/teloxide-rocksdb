//! [RocksDB] dialogue storage for [`teloxide-fork`].
//!
//! [RocksDB]: https://rocksdb.org/
//! [`teloxide-fork`]: https://github.com/teloxide-fork/teloxide

use futures::future::BoxFuture;
use rocksdb::{DBCompressionType, DBWithThreadMode, MultiThreaded};
use serde::{de::DeserializeOwned, Serialize};
use std::{
    collections::HashSet,
    convert::Infallible,
    fmt::{Debug, Display},
    sync::{Arc, Mutex},
};
use teloxide::{
    dispatching::dialogue::{Serializer, Storage, StorageKeysError},
    types::ChatId,
};
use thiserror::Error;
use tokio::task::{spawn_blocking, JoinError};

/// A persistent dialogue storage based on [RocksDB](https://rocksdb.org/).
pub struct RocksDbStorage<S> {
    backend: Arc<Backend>,
    serializer: S,
}

struct Backend {
    db: DBWithThreadMode<MultiThreaded>,
    // Serialize puts and check-and-delete so they cannot interleave.
    writes: Mutex<()>,
}

fn encode_key(ChatId(id): ChatId) -> [u8; 8] {
    id.to_le_bytes()
}

fn decode_key(key: &[u8]) -> Result<ChatId, RocksDbStorageError<Infallible>> {
    let bytes = key.try_into().map_err(|_| RocksDbStorageError::InvalidKeyLength(key.len()))?;
    Ok(ChatId(i64::from_le_bytes(bytes)))
}

/// An error returned from [`RocksDbStorage`].
#[derive(Debug, Error)]
pub enum RocksDbStorageError<SE>
where
    SE: Debug + Display,
{
    #[error("dialogue serialization error: {0}")]
    SerdeError(SE),

    #[error("RocksDB error: {0}")]
    RocksDbError(#[from] rocksdb::Error),

    #[error("RocksDB blocking task failed: {0}")]
    JoinError(#[from] JoinError),

    #[error("RocksDB write lock was poisoned")]
    WriteLockPoisoned,

    #[error("invalid RocksDB dialogue key length: expected 8 bytes, got {0}")]
    InvalidKeyLength(usize),

    /// Returned when removing a dialogue that does not exist.
    #[error("dialogue not found")]
    DialogueNotFound,
}

impl RocksDbStorageError<Infallible> {
    fn with_serializer_error<SE: Debug + Display>(self) -> RocksDbStorageError<SE> {
        match self {
            Self::SerdeError(never) => match never {},
            Self::RocksDbError(err) => RocksDbStorageError::RocksDbError(err),
            Self::JoinError(err) => RocksDbStorageError::JoinError(err),
            Self::WriteLockPoisoned => RocksDbStorageError::WriteLockPoisoned,
            Self::InvalidKeyLength(len) => RocksDbStorageError::InvalidKeyLength(len),
            Self::DialogueNotFound => RocksDbStorageError::DialogueNotFound,
        }
    }
}

impl<S> RocksDbStorage<S> {
    /// Creates a new [`RocksDbStorage`] with the given `path`, `serializer`,
    /// and `options`.
    pub async fn open(
        path: &str,
        serializer: S,
        options: Option<rocksdb::Options>,
    ) -> Result<Arc<Self>, RocksDbStorageError<Infallible>> {
        let path = path.to_owned();
        let backend = spawn_blocking(move || {
            let options = options.unwrap_or_else(|| {
                let mut opts = rocksdb::Options::default();
                opts.set_compression_type(DBCompressionType::Lz4);
                opts.create_if_missing(true);
                opts
            });
            let db = DBWithThreadMode::<MultiThreaded>::open(&options, path)?;
            Ok::<_, rocksdb::Error>(Arc::new(Backend { db, writes: Mutex::new(()) }))
        })
        .await??;
        Ok(Arc::new(Self { backend, serializer }))
    }

    /// Returns all stored chat IDs without deserializing dialogue values.
    pub async fn keys(self: Arc<Self>) -> Result<HashSet<ChatId>, RocksDbStorageError<Infallible>> {
        let backend = Arc::clone(&self.backend);
        spawn_blocking(move || {
            let mut keys = HashSet::new();
            let mut iter = backend.db.raw_iterator();
            iter.seek_to_first();
            while let Some(key) = iter.key() {
                keys.insert(decode_key(key)?);
                iter.next();
            }
            iter.status()?;
            Ok(keys)
        })
        .await?
    }
}

impl<S, D> Storage<D> for RocksDbStorage<S>
where
    S: Send + Sync + Serializer<D> + 'static,
    D: Send + Serialize + DeserializeOwned + 'static,
    <S as Serializer<D>>::Error: Debug + Display,
{
    type Error = RocksDbStorageError<<S as Serializer<D>>::Error>;

    /// Returns [`RocksDbStorageError::DialogueNotFound`] if a dialogue does not
    /// exist.
    fn remove_dialogue(
        self: Arc<Self>,
        chat_id: ChatId,
    ) -> BoxFuture<'static, Result<(), Self::Error>> {
        Box::pin(async move {
            let backend = Arc::clone(&self.backend);
            spawn_blocking(move || {
                let key = encode_key(chat_id);
                let _guard =
                    backend.writes.lock().map_err(|_| RocksDbStorageError::WriteLockPoisoned)?;
                if backend.db.get_pinned(key)?.is_none() {
                    return Err(RocksDbStorageError::DialogueNotFound);
                }
                backend.db.delete(key)?;
                Ok::<_, RocksDbStorageError<Infallible>>(())
            })
            .await?
            .map_err(RocksDbStorageError::with_serializer_error)
        })
    }

    fn update_dialogue(
        self: Arc<Self>,
        chat_id: ChatId,
        dialogue: D,
    ) -> BoxFuture<'static, Result<(), Self::Error>> {
        Box::pin(async move {
            let backend = Arc::clone(&self.backend);
            let bytes =
                self.serializer.serialize(&dialogue).map_err(RocksDbStorageError::SerdeError)?;
            spawn_blocking(move || {
                let _guard =
                    backend.writes.lock().map_err(|_| RocksDbStorageError::WriteLockPoisoned)?;
                backend.db.put(encode_key(chat_id), bytes)?;
                Ok::<_, RocksDbStorageError<Infallible>>(())
            })
            .await?
            .map_err(RocksDbStorageError::with_serializer_error)
        })
    }

    fn get_dialogue(
        self: Arc<Self>,
        chat_id: ChatId,
    ) -> BoxFuture<'static, Result<Option<D>, Self::Error>> {
        Box::pin(async move {
            let backend = Arc::clone(&self.backend);
            spawn_blocking(move || backend.db.get(encode_key(chat_id)))
                .await??
                .map(|bytes| {
                    self.serializer.deserialize(&bytes).map_err(RocksDbStorageError::SerdeError)
                })
                .transpose()
        })
    }

    fn keys(
        self: Arc<Self>,
    ) -> BoxFuture<'static, Result<HashSet<ChatId>, StorageKeysError<Self::Error>>> {
        Box::pin(async move {
            Self::keys(self)
                .await
                .map_err(|err| StorageKeysError::Backend(err.with_serializer_error()))
        })
    }
}
