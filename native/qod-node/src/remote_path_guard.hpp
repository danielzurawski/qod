#pragma once

#include "duckdb.hpp"

#include <string>

namespace qod {

//! The name of the file system RegisterRemotePathGuard registers.
extern const char *const kRemotePathGuardName;

//! Whether `path` is a remote object URL (az, azure, abfs, abfss, s3, s3a, s3n, r2, gs, gcs, http,
//! https; the scheme in any case) whose path, after its authority, holds a "." or ".." segment,
//! "/" and "\" both separating segments and "%2e" read as ".". A store may resolve such a segment
//! after a secret was chosen for the path as written, so the request would reach an object the
//! secret's scope never named.
bool HasRelativeRemoteSegment(const std::string &path);

//! Registers on `db`, right after it opens and before any SQL runs, a file system that claims every path
//! HasRelativeRemoteSegment accepts ahead of every other file system (it is "manually set", which
//! DuckDB's virtual file system honours first) and refuses every operation on it, for every
//! principal and for files a catalog lists. A superuser who disables it by name gets DuckDB's own
//! refusal of a disabled file system instead, so the path still opens nothing.
void RegisterRemotePathGuard(duckdb::DatabaseInstance &db);

} // namespace qod
