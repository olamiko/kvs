use crate::error::KvsError;

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::ffi::OsStr;
use std::fs::OpenOptions;
use std::fs::{self, File};
use std::io::BufReader;
use std::io::BufWriter;
use std::io::{prelude::*, SeekFrom};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::{io, result};

/// Result type for the kvs crate
pub type Result<T> = result::Result<T, KvsError>;

const COMPACTION_THRESHOLD: u64 = 1024 * 1024;

/// The trait for kvs store
pub trait KvsEngine {
    fn open(path: impl Into<PathBuf>) -> Result<Self>
    where
        Self: Sized;
    fn set(&mut self, key: String, value: String) -> Result<()>;
    fn get(&mut self, key: String) -> Result<Option<String>>;
    fn remove(&mut self, key: String) -> Result<()>;
}

/// The store for kvs crate
pub struct KvStore {
    // directory for the log and other data
    path: PathBuf,
    // map generation number to the file reader
    readers: HashMap<u64, BufReaderWithPos<File>>,
    // writer of the current log
    writer: BufWriterWithPos<File>,
    current_gen: u64,
    index: BTreeMap<String, CommandPos>,
    // the number of bytes representing "stale" commands that could be
    // deleted during a compaction
    uncompacted: u64,
}

/// The command set for serialization and storage
#[derive(Debug, Serialize, Deserialize)]
enum KvsLogLine {
    Set { key: String, value: String },
    Rm { key: String },
}

/// Represents the position and length of a serialized command in the log
struct CommandPos {
    gen: u64,
    pos: u64,
    len: u64,
}

impl From<(u64, Range<u64>)> for CommandPos {
    fn from((gen, range): (u64, Range<u64>)) -> Self {
        CommandPos {
            gen,
            pos: range.start,
            len: range.end - range.start,
        }
    }
}

struct BufReaderWithPos<R: Read + Seek> {
    reader: BufReader<R>,
    pos: u64,
}

impl<R: Read + Seek> BufReaderWithPos<R> {
    fn new(mut inner: R) -> Result<Self> {
        let pos = inner.stream_position()?;
        Ok(BufReaderWithPos {
            reader: BufReader::new(inner),
            pos,
        })
    }
    fn is_empty(&mut self) -> Result<bool> {
        Ok(self.reader.fill_buf()?.is_empty())
    }
}

impl<R: Read + Seek> Read for BufReaderWithPos<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let len = self.reader.read(buf)?;
        self.pos += len as u64;
        Ok(len)
    }
    fn read_exact(&mut self, buf: &mut [u8]) -> io::Result<()> {
        self.reader.read_exact(buf)?;
        self.pos += buf.len() as u64;
        Ok(())
    }
}

impl<R: Read + Seek> Seek for BufReaderWithPos<R> {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        self.pos = self.reader.seek(pos)?;
        Ok(self.pos)
    }
}

struct BufWriterWithPos<W: Write + Seek> {
    writer: BufWriter<W>,
    pos: u64,
}

impl<W: Write + Seek> BufWriterWithPos<W> {
    fn new(mut inner: W) -> Result<Self> {
        let pos = inner.stream_position()?;
        Ok(BufWriterWithPos {
            writer: BufWriter::new(inner),
            pos,
        })
    }
}

impl<W: Write + Seek> Write for BufWriterWithPos<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let len = self.writer.write(buf)?;
        self.pos += len as u64;
        Ok(len)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
    }
}

impl<W: Write + Seek> Seek for BufWriterWithPos<W> {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        self.pos = self.writer.seek(pos)?;
        Ok(self.pos)
    }
}

impl KvsEngine for KvStore {
    /// Sets the value of a string key to a string
    ///
    /// If the key already exists, the previous value will be overwritten.
    ///
    /// # Errors
    ///
    /// It propagates I/O or serialization errors during writing the log
    ///
    /// ```
    /// # use crate::kvs::KvsEngine;
    /// # use std::path::Path;
    /// # use kvs::{KvStore, Result};
    /// #
    /// # fn main() -> Result<()> {
    /// # let mut store = KvStore::open(Path::new(".")).unwrap();
    /// store.set("name".to_string(), "olamide".to_string());
    /// assert_eq!(store.get("name".to_string())?, Some("olamide".to_string()));
    /// # Ok(())
    /// # }
    /// ```
    fn set(&mut self, key: String, value: String) -> Result<()> {
        let logline = KvsLogLine::Set {
            key: key.clone(),
            value: value.clone(),
        };

        let start_pos = self.writer.pos;
        serialize_to_log(&mut self.writer, logline)?;

        // place the element in the index
        if let Some(old_cmd) = self
            .index
            .insert(key, (self.current_gen, start_pos..self.writer.pos).into())
        {
            self.uncompacted += old_cmd.len;
        }

        // check for defragmentation
        if self.uncompacted > COMPACTION_THRESHOLD {
            self.compaction()?;
        }
        Ok(())
    }

    /// Gets the string value of a given string key
    ///
    /// Returns `None` if the given key does not exist
    ///
    /// # Errors
    ///
    /// It propagates I/O or deserialization errors during log replay.
    /// Also returns `KvsError::UnexpectedCommandType` if the given command type is unexpected
    ///
    /// ```
    /// # use crate::kvs::KvsEngine;
    /// # use std::path::Path;
    /// # use kvs::{KvStore, Result};
    /// #
    /// # fn main() -> Result<()> {
    /// # let mut store = KvStore::open(Path::new(".")).unwrap();
    /// # store.set("name".to_string(), "olamide".to_string());
    /// assert_eq!(store.get("name".to_string())?, Some("olamide".to_string()));
    /// # Ok(())
    /// # }
    /// ```
    fn get(&mut self, key: String) -> Result<Option<String>> {
        if let Some(cmd_pos) = self.index.get(&key) {
            let reader = self
                .readers
                .get_mut(&cmd_pos.gen)
                .expect("Cannot find log reader");
            reader.seek(SeekFrom::Start(cmd_pos.pos))?;
            if let KvsLogLine::Set { key: _, value } = deserialize_from_log(reader)? {
                Ok(Some(value))
            } else {
                Err(KvsError::UnexpectedCommandType)
            }
        } else {
            Ok(None)
        }
    }

    /// Removes a key from the store
    ///
    /// If the key does not exist, throws an error.
    ///
    /// # Errors
    ///
    /// It propagates I/O or serialization errors during writing the log
    /// ```
    /// # use crate::kvs::KvsEngine;
    /// # use std::path::Path;
    /// # use kvs::{KvStore, Result};
    /// #
    /// # fn main() -> Result<()> {
    /// # let mut store = KvStore::open(Path::new(".")).unwrap();
    /// # store.set("name".to_string(), "olamide".to_string());
    /// store.remove("name".to_string());
    /// # assert_eq!(store.get("name".to_string())?, None);
    /// # Ok(())
    /// # }
    /// ```
    fn remove(&mut self, key: String) -> Result<()> {
        // Assert the key is in the index
        if !self.index.contains_key(&key) {
            return Err(KvsError::KeyDoesNotExist);
        }
        let logline = KvsLogLine::Rm { key: key.clone() };
        serialize_to_log(&mut self.writer, logline)?;
        // remove the element from the index
        if let Some(old_cmd) = self.index.remove(&key) {
            self.uncompacted += old_cmd.len;
        }
        Ok(())
    }
    /// Opens a `KvStore` with the given path
    ///
    /// This will create a new directory if the given one does not exist
    ///
    /// # Errors
    ///
    /// It propagates I/O or deserialization errors during log replay
    ///
    /// ```
    /// # use crate::kvs::KvsEngine;
    /// # use std::path::Path;
    /// # use kvs::{KvStore, Result};
    /// #
    /// # fn main() -> Result<()> {
    /// # let mut store = KvStore::open(Path::new(".")).unwrap();
    /// # }
    /// ```
    fn open(path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        fs::create_dir_all(&path)?;

        let mut index = BTreeMap::new();
        let mut readers = HashMap::new();

        let gen_list = sorted_gen_list(&path)?;
        let mut uncompacted = 0;

        for &gen in &gen_list {
            let mut reader = BufReaderWithPos::new(File::open(log_path(&path, gen))?)?;
            uncompacted += load(gen, &mut reader, &mut index)?;
            readers.insert(gen, reader);
        }

        let current_gen = gen_list.last().unwrap_or(&0) + 1;
        let writer = new_log_file(&path, current_gen, &mut readers)?;

        Ok(KvStore {
            path,
            readers,
            writer,
            current_gen,
            index,
            uncompacted,
        })
    }

    // fn open(path: impl Into<PathBuf>) -> Result<Self> where Self: Sized {
    //     todo!()
    // }
}

impl KvStore {
    /// Clears stale entries in the log
    fn compaction(&mut self) -> Result<()> {
        // Increase current gen by 2. Current gen + 1 is for the compaction file.

        let compaction_gen = self.current_gen + 1;
        self.current_gen += 2;
        self.writer = self.new_log_file(self.current_gen)?;

        let mut compaction_writer = self.new_log_file(compaction_gen)?;

        let mut new_pos = 0;

        for cmd_pos in &mut self.index.values_mut() {
            let reader = self
                .readers
                .get_mut(&cmd_pos.gen)
                .expect("Cannot find log reader");
            if reader.pos != cmd_pos.pos {
                reader.seek(SeekFrom::Start(cmd_pos.pos))?;
            }

            let mut entry_reader = reader.take(cmd_pos.len);
            let len = io::copy(&mut entry_reader, &mut compaction_writer)?;

            *cmd_pos = (compaction_gen, new_pos..new_pos + len).into();
            new_pos += len;
        }

        // remove stale log files
        let stale_gens: Vec<_> = self
            .readers
            .keys()
            .filter(|&&gen| gen < compaction_gen)
            .cloned()
            .collect();

        for stale_gen in stale_gens {
            self.readers.remove(&stale_gen);
            fs::remove_file(log_path(&self.path, stale_gen))?;
        }

        self.uncompacted = 0;

        Ok(())
    }

    /// Create a new log file with given generation number and add the reader to the readers map
    ///
    /// Returns the writer to the log
    fn new_log_file(&mut self, gen: u64) -> Result<BufWriterWithPos<File>> {
        new_log_file(&self.path, gen, &mut self.readers)
    }
}

fn new_log_file(
    path: &Path,
    gen: u64,
    readers: &mut HashMap<u64, BufReaderWithPos<File>>,
) -> Result<BufWriterWithPos<File>> {
    let path = log_path(path, gen);
    let writer = BufWriterWithPos::new(OpenOptions::new().create(true).append(true).open(&path)?)?;
    readers.insert(gen, BufReaderWithPos::new(File::open(&path)?)?);
    Ok(writer)
}

fn serialize_to_log(write_handle: &mut BufWriterWithPos<File>, logline: KvsLogLine) -> Result<()> {
    let mut s = flexbuffers::FlexbufferSerializer::new();
    logline.serialize(&mut s)?;
    // serialize to the log
    let size: u32 = s.view().len().try_into().unwrap();
    write_handle.write_all(&(size.to_le_bytes()))?;
    write_handle.write_all(s.take_buffer().as_slice())?;
    write_handle.flush()?;
    Ok(())
}

fn deserialize_from_log(reader: &mut BufReaderWithPos<File>) -> Result<KvsLogLine> {
    let mut buffer = [0u8; 4];
    reader.read_exact(&mut buffer)?;
    let size = u32::from_le_bytes(buffer).try_into()?;

    let mut logline = vec![0u8; size];
    reader.read_exact(&mut logline)?;
    let r = flexbuffers::Reader::get_root(logline.as_slice())?;
    let kvslogline = KvsLogLine::deserialize(r)?;
    Ok(kvslogline)
}

fn load(
    gen: u64,
    reader: &mut BufReaderWithPos<File>,
    index: &mut BTreeMap<String, CommandPos>,
) -> Result<u64> {
    let mut pos = reader.seek(SeekFrom::Start(0))?;
    let mut uncompacted = 0;
    while !reader.is_empty()? {
        let kvslogline = deserialize_from_log(reader)?;
        let new_pos = reader.pos;
        match kvslogline {
            KvsLogLine::Set { key, .. } => {
                if let Some(old_cmd) = index.insert(key, (gen, pos..new_pos).into()) {
                    uncompacted += old_cmd.len;
                }
            }
            KvsLogLine::Rm { key } => {
                if let Some(old_cmd) = index.remove(&key) {
                    uncompacted += old_cmd.len;
                }
                uncompacted += new_pos - pos;
            }
        }
        pos = new_pos;
    }
    Ok(uncompacted)
}

fn log_path(path: &Path, gen: u64) -> PathBuf {
    path.join(format!("{}.log", gen))
}

fn sorted_gen_list(path: &Path) -> Result<Vec<u64>> {
    let mut gen_list: Vec<u64> = fs::read_dir(path)?
        .flat_map(|res| -> Result<_> { Ok(res?.path()) })
        .filter(|path| path.is_file() && path.extension() == Some("log".as_ref()))
        .flat_map(|path| {
            path.file_name()
                .and_then(OsStr::to_str)
                .map(|s| s.trim_end_matches(".log"))
                .map(str::parse::<u64>)
        })
        .flatten()
        .collect();
    gen_list.sort_unstable();
    Ok(gen_list)
}
