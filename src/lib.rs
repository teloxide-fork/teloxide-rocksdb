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
    sync::{Arc, Mutex, MutexGuard},
};
use teloxide::{
    dispatching::dialogue::{DialogueKey, Serializer, Storage, StorageKeys},
    types::{BusinessConnectionId, ChatId},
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

impl Backend {
    fn lock_writes(&self) -> Result<MutexGuard<'_, ()>, RocksDbStorageError<Infallible>> {
        self.writes.lock().map_err(|_| RocksDbStorageError::WriteLockPoisoned)
    }
}

const BUSINESS_KEY_V1: u8 = 1;

fn encode_key(key: DialogueKey) -> Vec<u8> {
    let bytes = key.chat_id.0.to_le_bytes();
    match key.business_connection_id {
        None => bytes.to_vec(),
        Some(BusinessConnectionId(id)) => {
            let mut encoded = Vec::with_capacity(1 + bytes.len() + id.len());
            encoded.push(BUSINESS_KEY_V1);
            encoded.extend_from_slice(&bytes);
            encoded.extend_from_slice(id.as_bytes());
            encoded
        }
    }
}

fn decode_key(key: &[u8]) -> Result<DialogueKey, RocksDbStorageError<Infallible>> {
    if let Ok(bytes) = <[u8; 8]>::try_from(key) {
        return Ok(ChatId(i64::from_le_bytes(bytes)).into());
    }
    let Some((&version, payload)) = key.split_first() else {
        return Err(RocksDbStorageError::InvalidKeyLength(key.len()));
    };
    let Some((chat, id)) = payload.split_first_chunk::<8>() else {
        return Err(RocksDbStorageError::InvalidKeyLength(key.len()));
    };
    if version != BUSINESS_KEY_V1 {
        return Err(RocksDbStorageError::UnknownKeyVersion(version));
    }
    let id = std::str::from_utf8(id).map_err(RocksDbStorageError::InvalidBusinessConnectionId)?;
    Ok(DialogueKey::business(
        ChatId(i64::from_le_bytes(*chat)),
        BusinessConnectionId(id.to_owned()),
    ))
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

    #[error("invalid RocksDB dialogue key length: expected at least 8 bytes, got {0}")]
    InvalidKeyLength(usize),

    #[error("unknown RocksDB dialogue key version: {0}")]
    UnknownKeyVersion(u8),

    #[error("invalid UTF-8 in RocksDB business connection ID: {0}")]
    InvalidBusinessConnectionId(#[source] std::str::Utf8Error),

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
            Self::UnknownKeyVersion(version) => RocksDbStorageError::UnknownKeyVersion(version),
            Self::InvalidBusinessConnectionId(err) => {
                RocksDbStorageError::InvalidBusinessConnectionId(err)
            }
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

    /// Returns all stored dialogue keys without deserializing values.
    pub async fn keys(
        self: Arc<Self>,
    ) -> Result<HashSet<DialogueKey>, RocksDbStorageError<Infallible>> {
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
        key: DialogueKey,
    ) -> BoxFuture<'static, Result<(), Self::Error>> {
        Box::pin(async move {
            let backend = Arc::clone(&self.backend);
            spawn_blocking(move || {
                let key = encode_key(key);
                let _guard = backend.lock_writes()?;
                if backend.db.get_pinned(&key)?.is_none() {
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
        key: DialogueKey,
        dialogue: D,
    ) -> BoxFuture<'static, Result<(), Self::Error>> {
        Box::pin(async move {
            let backend = Arc::clone(&self.backend);
            let bytes =
                self.serializer.serialize(&dialogue).map_err(RocksDbStorageError::SerdeError)?;
            spawn_blocking(move || {
                let _guard = backend.lock_writes()?;
                backend.db.put(encode_key(key), bytes)?;
                Ok::<_, RocksDbStorageError<Infallible>>(())
            })
            .await?
            .map_err(RocksDbStorageError::with_serializer_error)
        })
    }

    fn get_dialogue(
        self: Arc<Self>,
        key: DialogueKey,
    ) -> BoxFuture<'static, Result<Option<D>, Self::Error>> {
        Box::pin(async move {
            let backend = Arc::clone(&self.backend);
            spawn_blocking(move || backend.db.get(encode_key(key)))
                .await??
                .map(|bytes| {
                    self.serializer.deserialize(&bytes).map_err(RocksDbStorageError::SerdeError)
                })
                .transpose()
        })
    }

    fn get_or_insert_dialogue(
        self: Arc<Self>,
        key: DialogueKey,
        default: fn() -> D,
        reset_incompatible: bool,
    ) -> BoxFuture<'static, Result<D, Self::Error>> {
        Box::pin(async move {
            let key = Arc::new(encode_key(key));
            let mut candidate = None;
            loop {
                let backend = Arc::clone(&self.backend);
                let read_key = Arc::clone(&key);
                let observed =
                    spawn_blocking(move || backend.db.get(read_key.as_slice())).await??;
                if let Some(bytes) = &observed {
                    match self.serializer.deserialize(bytes) {
                        Ok(dialogue) => return Ok(dialogue),
                        Err(err) if !reset_incompatible => {
                            return Err(RocksDbStorageError::SerdeError(err))
                        }
                        Err(_) => {}
                    }
                }

                let (dialogue, bytes) = match candidate.take() {
                    Some(candidate) => candidate,
                    None => {
                        let dialogue = default();
                        let bytes = self
                            .serializer
                            .serialize(&dialogue)
                            .map_err(RocksDbStorageError::SerdeError)?;
                        (dialogue, bytes)
                    }
                };
                let backend = Arc::clone(&self.backend);
                let write_key = Arc::clone(&key);
                // Recheck under the same lock used by every writer. Never overwrite a
                // concurrent insert/update based on an earlier missing or corrupt value.
                let unused = spawn_blocking(move || {
                    let _guard = backend.lock_writes()?;
                    if backend.db.get_pinned(write_key.as_slice())?.as_deref()
                        == observed.as_deref()
                    {
                        backend.db.put(write_key.as_slice(), bytes)?;
                        Ok::<_, RocksDbStorageError<Infallible>>(None)
                    } else {
                        Ok(Some(bytes))
                    }
                })
                .await?
                .map_err(RocksDbStorageError::with_serializer_error)?;
                match unused {
                    None => return Ok(dialogue),
                    Some(bytes) => candidate = Some((dialogue, bytes)),
                }
            }
        })
    }
}

impl<S: Send + Sync + 'static> StorageKeys for RocksDbStorage<S> {
    type Error = RocksDbStorageError<Infallible>;

    fn keys(self: Arc<Self>) -> BoxFuture<'static, Result<HashSet<DialogueKey>, Self::Error>> {
        Box::pin(Self::keys(self))
    }
}
