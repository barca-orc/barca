//! Selected ordinal positions: sparse tuples keep correlation without a product-sized map.
use barca_model::BarcaError;
use futures::executor::block_on;
use std::sync::Mutex;

struct State {
    connection: libsql::Connection,
    current: Option<(usize, usize)>,
}
pub(super) struct Selection {
    state: Mutex<State>,
    _directory: tempfile::TempDir,
    pub len: usize,
}
fn scratch(error: impl std::fmt::Display) -> BarcaError {
    BarcaError::Other(format!("prediction selection scratch: {error}"))
}
impl Selection {
    pub fn build(
        positions: impl Iterator<Item = Result<usize, BarcaError>>,
    ) -> Result<Self, BarcaError> {
        let directory = tempfile::tempdir()?;
        let database =
            block_on(libsql::Builder::new_local(directory.path().join("selection.db")).build())
                .map_err(scratch)?;
        let connection = database.connect().map_err(scratch)?;
        block_on(connection.execute_batch("PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA cache_size=-128; PRAGMA mmap_size=0; PRAGMA temp_store=FILE; CREATE TABLE selected (id INTEGER PRIMARY KEY, original BLOB NOT NULL UNIQUE); BEGIN;")).map_err(scratch)?;
        let insert = block_on(connection.prepare("INSERT INTO selected VALUES (?1, ?2)"))
            .map_err(scratch)?;
        let mut len = 0;
        for position in positions {
            insert.reset();
            block_on(insert.execute(libsql::params![
                i64::try_from(len).map_err(scratch)?,
                position?.to_be_bytes().to_vec()
            ]))
            .map_err(scratch)?;
            len += 1;
        }
        drop(insert);
        block_on(connection.execute_batch("COMMIT")).map_err(scratch)?;
        Ok(Self {
            state: Mutex::new(State {
                connection,
                current: None,
            }),
            _directory: directory,
            len,
        })
    }
    pub fn at(&self, at: usize) -> Result<usize, BarcaError> {
        let mut state = self.state.lock().map_err(scratch)?;
        if let Some((known, original)) = state.current
            && known == at
        {
            return Ok(original);
        }
        let mut rows = block_on(state.connection.query(
            "SELECT original FROM selected WHERE id = ?1",
            [i64::try_from(at).map_err(scratch)?],
        ))
        .map_err(scratch)?;
        let row = block_on(rows.next())
            .map_err(scratch)?
            .ok_or_else(|| scratch("position outside selection"))?;
        let bytes: Vec<u8> = row.get(0).map_err(scratch)?;
        let original = usize::from_be_bytes(
            bytes
                .try_into()
                .map_err(|_| scratch("invalid ordinal width"))?,
        );
        state.current = Some((at, original));
        Ok(original)
    }
    pub fn before(&self, original: usize) -> Result<usize, BarcaError> {
        let state = self.state.lock().map_err(scratch)?;
        let mut rows = block_on(state.connection.query(
            "SELECT id FROM selected WHERE original >= ?1 ORDER BY original LIMIT 1",
            [original.to_be_bytes().to_vec()],
        ))
        .map_err(scratch)?;
        match block_on(rows.next()).map_err(scratch)? {
            Some(row) => Ok(row.get::<i64>(0).map_err(scratch)? as usize),
            None => Ok(self.len),
        }
    }
}
