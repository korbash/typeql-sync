//! Файл позиции и незавершённой попытки принадлежит загрузчику.
use super::{key, load, store};
use crate::model::{Checkpoint, CheckpointStore};
use anyhow::{Result, anyhow, bail};
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};

// Параллельный запуск дочернего процесса может кратко удерживать копию
// дескриптора между fork и exec. Закрытия родительской копии тогда мало.
struct WriterLock(fs::File);
impl Drop for WriterLock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

pub struct FileCheckpointStore {
    root: PathBuf,
}
impl FileCheckpointStore {
    pub fn new(root: &Path) -> Self {
        Self {
            root: root.to_owned(),
        }
    }
    fn path(&self, entry: &str, generation: u64) -> PathBuf {
        self.root
            .join("entries")
            .join(key(entry))
            .join(format!("g{generation}"))
            .join("checkpoint.json")
    }
}
impl CheckpointStore for FileCheckpointStore {
    fn lock(&self, entry: &str) -> Result<Box<dyn Send>> {
        let path = self.root.join("locks").join(format!("{}.lock", key(entry)));
        super::durable_dir(path.parent().expect("каталог блокировок"))?;
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)
            .map_err(|e| anyhow!("блокировка входа `{entry}`: {e}"))?;
        match file.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => bail!(
                "вход `{entry}` уже ведёт другой писатель: двух писателей на один вход быть не должно"
            ),
            Err(e) => bail!("блокировка входа `{entry}`: {e}"),
        }
        Ok(Box::new(WriterLock(file)))
    }
    fn read(&self, entry: &str, generation: u64) -> Result<Checkpoint> {
        Ok(load(&self.path(entry, generation))?.unwrap_or_default())
    }
    fn save(&self, entry: &str, generation: u64, checkpoint: &Checkpoint) -> Result<()> {
        let path = self.path(entry, generation);
        // Писатель уже держит lock. Временные файлы других входов не трогаем.
        let dir = path.parent().unwrap();
        super::durable_dir(dir)?;
        for item in fs::read_dir(dir)? {
            let item = item?;
            if item.file_name().to_string_lossy().starts_with(".tmp") && item.file_type()?.is_file()
            {
                fs::remove_file(item.path())?;
            }
        }
        store(&path, checkpoint)
    }
}
