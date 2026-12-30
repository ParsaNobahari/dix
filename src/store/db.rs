use std::{
  collections::HashMap,
  fmt::{
    self,
    Display,
  },
};

use misstep::{
  Result,
  ResultExt as _,
};
use rusqlite::{
  Connection,
  OpenFlags,
};
use size::Size;

use crate::{
  AddedReferrers,
  DiffReport,
  DiffStatus,
  StorePath,
  StorePathInfo,
  StoreSnapshot,
  store::{
    StoreBackend,
    queries,
  },
};

#[derive(Debug)]
pub struct DbConnection {
  path: String,
  conn: Connection,
}

impl Display for DbConnection {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "DBConnection({})", self.path)
  }
}

impl DbConnection {
  /// Opens a read-only connection to the database at `path`.
  ///
  /// # Errors
  ///
  /// Returns an error if the database cannot be opened or configured.
  pub fn open(path: impl AsRef<str>) -> Result<Self> {
    let path = path.as_ref().to_owned();
    let conn = open_connection(&path)?;
    Ok(Self { path, conn })
  }
}

impl StoreSnapshot {
  /// Collect direct reverse dependencies in this closure.
  ///
  /// # Errors
  /// Returns an error if the local Nix database cannot be read.
  pub fn added_referrers(&self, report: &DiffReport) -> Result<AddedReferrers> {
    let db = DbConnection::open(super::DATABASE_PATH)?;
    self.query_referrers(&db, report)
  }

  fn query_referrers(
    &self,
    db: &DbConnection,
    report: &DiffReport,
  ) -> Result<AddedReferrers> {
    let mut parents: AddedReferrers = report
      .diffs
      .iter()
      .filter(|diff| diff.status() == DiffStatus::Added)
      .map(|diff| (diff.name.clone(), Default::default()))
      .collect();
    let names = self
      .closure
      .iter()
      .map(|info| (&info.path, info.path.name_and_version().0))
      .collect::<HashMap<_, _>>();

    for (&path, &name) in &names {
      let Some(referrers) = parents.get_mut(name) else {
        continue;
      };
      for parent in query_store_paths(&db.conn, queries::REFERRERS, path)? {
        if let Some(&parent_name) = names.get(&parent)
          && parent_name != name
        {
          referrers.insert(parent_name.to_owned());
        }
      }
    }
    parents.retain(|_, names| !names.is_empty());
    Ok(parents)
  }
}

impl StoreBackend for DbConnection {
  fn query_system_derivations(
    &self,
    system: &StorePath,
  ) -> Result<Vec<StorePath>> {
    query_store_paths(&self.conn, queries::QUERY_SYSTEM_DERIVATIONS, system)
  }

  fn query_closure_path_info(
    &self,
    path: &StorePath,
  ) -> Result<Vec<StorePathInfo>> {
    query_store_path_info(&self.conn, path)
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::{
    diff_store_snapshots,
    store::{
      query_store_snapshot_with_backend,
      test_utils::{
        create_diamond_test_db,
        fixtures::store_path,
      },
    },
  };

  #[test]
  fn shared_dependency_only_lists_parents_in_the_new_closure() -> Result<()> {
    let db = create_diamond_test_db()?;
    let conn = DbConnection::open(db.db_path().to_string_lossy())?;
    let root = StorePath::try_from(store_path("package-b"))?;
    let old = StoreSnapshot {
      closure:  vec![],
      selected: vec![],
    };
    let new = query_store_snapshot_with_backend(&conn, &root)?;
    let report = diff_store_snapshots(&old, &new);
    let parents = new.query_referrers(&conn, &report)?;
    assert_eq!(parents["package-d"], ["package-b".to_owned()].into());
    Ok(())
  }
}

fn open_connection(path: &str) -> Result<Connection> {
  tracing::debug!(database_path = path, "opening sqlite connection");
  let inner = Connection::open_with_flags(
    path,
    OpenFlags::SQLITE_OPEN_READ_ONLY // We only run queries, safeguard against corrupting the DB.
      | OpenFlags::SQLITE_OPEN_NO_MUTEX // Part of the default flags, rusqlite takes care of locking anyways.
      | OpenFlags::SQLITE_OPEN_URI,
  )
  .with_context(|| format!("failed to connect to Nix database at {path}"))?;
  tracing::debug!(
    database_path = path,
    "sqlite connection opened successfully"
  );

  // Perform a batched query to set some settings using PRAGMA
  // the main performance bottleneck when dix was run before
  // was that the database file has to be brought from disk into
  // memory.
  //
  // We read a large part of the DB anyways in each query,
  // so it makes sense to set aside a large region of memory-mapped
  // I/O prevent incurring page faults which can be done using
  // `mmap_size`.
  //
  // This made a performance difference of about 500ms (but only
  // when it was first run for a long time!).
  //
  // The file pages of the store can be evicted from main memory
  // using:
  //
  // ```bash
  // dd of=/nix/var/nix/db/db.sqlite oflag=nocache conv=notrunc,fdatasync count=0
  // ```
  //
  // If you want to test this. Source: <https://unix.stackexchange.com/questions/36907/drop-a-specific-file-from-the-linux-filesystem-cache>.
  //
  // Documentation about the settings can be found here: <https://www.sqlite.org/pragma.html>
  //
  // [0]: 256MB, enough to fit the whole DB (at least on my system - Dragyx).
  // [1]: Always store temporary tables in memory.
  inner
    .execute_batch(
      "
        PRAGMA mmap_size=268435456; -- See [0].
        PRAGMA temp_store=2; -- See [1].
        PRAGMA query_only;
      ",
    )
    .with_context(|| format!("failed to cache Nix database at {path}"))?;
  Ok(inner)
}

fn query_store_paths(
  conn: &Connection,
  query: &str,
  path: &StorePath,
) -> Result<Vec<StorePath>> {
  let mut query = conn.prepare_cached(query)?;
  let rows = query.query_map([path.as_str()], |row| row.get::<_, String>(0))?;

  let mut paths = Vec::new();
  for row in rows {
    paths.push(StorePath::try_from(row?)?);
  }

  Ok(paths)
}

fn query_store_path_info(
  conn: &Connection,
  path: &StorePath,
) -> Result<Vec<StorePathInfo>> {
  let mut query = conn.prepare_cached(queries::QUERY_CLOSURE_PATH_INFO)?;
  let rows = query.query_map([path.as_str()], |row| {
    Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
  })?;

  let mut infos = Vec::new();
  for row in rows {
    let (path, nar_size) = row?;
    infos.push(StorePathInfo {
      path:     StorePath::try_from(path)?,
      nar_size: Size::from_bytes(nar_size),
    });
  }

  Ok(infos)
}
