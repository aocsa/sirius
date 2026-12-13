// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
#pragma once

#include "sirius_context.hpp"

#include <duckdb/main/connection.hpp>
#include <duckdb/main/database.hpp>

#include <atomic>
#include <stdexcept>

namespace sirius::ffi {

// Both C entry points and the embedded FFI share process-global GPU resources.
// Acquire before constructing the engine and release only after its teardown.
class engine_lease {
 public:
  engine_lease()
  {
    if (active.test_and_set()) { throw std::runtime_error("A Sirius engine is already active"); }
  }
  ~engine_lease() { active.clear(); }
  engine_lease(const engine_lease&)            = delete;
  engine_lease& operator=(const engine_lease&) = delete;

 private:
  inline static std::atomic_flag active{};
};

// The private DuckDB connection and its registered Sirius state. Destruction
// order matters: the engine must outlive the connection and database.
struct registered_engine {
  engine_lease lease;
  duckdb::shared_ptr<duckdb::SiriusContext> context;
  duckdb::unique_ptr<duckdb::DuckDB> db;
  duckdb::unique_ptr<duckdb::Connection> conn;

  void bring_up(const parsed_sirius_config& config);
  ~registered_engine();
};

}  // namespace sirius::ffi
