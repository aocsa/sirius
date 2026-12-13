#pragma once

#include "exchange/transport.hpp"
#include "exchange/wire.hpp"

#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <map>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>

namespace phase2_ledger {
using U64                 = std::uint64_t;
inline const bool enabled = std::getenv("BRIDGE_LEDGER") != nullptr;

// transport::send resolves optional numbers synchronously on the calling thread.
// No inference from arrival order (or the unrelated process-local data_batch id).
inline thread_local std::optional<U64> resolved;

struct Key {
  bool send;
  U64 stream, sender, receiver;
  std::optional<U64> batch;
  auto operator<=>(const Key&) const = default;
};

struct Record {
  U64 counted{}, bytes{}, local_id{};
  U64 headers{}, rows{}, logical{}, packed{}, transfer{}, writes{};
  bool alignment_ok{};
  const char* tier = "unknown";
};
inline std::mutex mutex;
inline std::map<Key, Record> records;

// A remote outgoing_batch requires GPU input. incoming_batch::seal constructs
// the representation in its landing tier, before the inbound queue sees it.
inline void layout(Key key, const sirius::exchange::batch_header& header, bool host)
{
  U64 logical = 0, cursor = 0;
  bool aligned = true;
  for (const auto& buffer : sirius::exchange::stream_map(header.columns)) {
    logical += buffer.size;  // includes mask buffers, excludes inter-buffer gaps
    cursor = rmm::align_up(cursor, sirius::exchange::stream_alignment);
    aligned &= buffer.offset == cursor;
    cursor += buffer.size;
  }
  std::lock_guard lock(mutex);
  auto& r = records[key];
  ++r.headers;
  r.rows         = header.rows;
  r.logical      = logical;
  r.packed       = header.stream_bytes;
  r.alignment_ok = aligned && cursor == header.stream_bytes;
  r.tier         = host ? "host" : "gpu";
}

// Count actual posted writes / validated copy-ins, not frame capacities or
// notification sizes. Multiple writes can precede the service's send counter.
inline void transfer(Key key, U64 bytes)
{
  std::lock_guard lock(mutex);
  auto& r = records[key];
  r.transfer += bytes;
  ++r.writes;
}

inline void account(Key key, U64 bytes, U64 local_id)
{
  std::lock_guard lock(mutex);
  auto& r = records[key];
  ++r.counted;
  r.bytes += bytes;
  r.local_id = local_id;
}

inline void finish()
{
  if (!enabled) return;
  const auto rank = std::getenv("SIRIUS_EXCHANGE_WORKER");
  if (!rank) throw std::runtime_error("BRIDGE_LEDGER needs SIRIUS_EXCHANGE_WORKER");
  std::lock_guard lock(mutex);
  std::ofstream out;
  out.exceptions(std::ios::badbit | std::ios::failbit);
  out.open(std::string("rank-") + rank + ".ledger.tsv");
  out << "side\tquery\tstream\tedge\tsender\treceiver\tbatch\tlocal_id\tcounted\tbytes"
         "\theaders\trows\ttier\tlogical\tpacked\talignment_ok\ttransfer\twrites\n";
  constexpr auto mask = (U64{1} << sirius::exchange::query_stream_bits) - 1;
  for (const auto& [k, r] : records) {
    out << (k.send ? "send" : "receive") << '\t' << sirius::exchange::query_of(k.stream) << '\t'
        << k.stream << '\t' << (k.stream & mask) << '\t' << k.sender << '\t' << k.receiver << '\t'
        << (k.batch ? std::to_string(*k.batch) : "unresolved") << '\t' << r.local_id << '\t'
        << r.counted << '\t' << r.bytes << '\t' << r.headers << '\t' << r.rows << '\t' << r.tier
        << '\t' << r.logical << '\t' << r.packed << '\t' << r.alignment_ok << '\t' << r.transfer
        << '\t' << r.writes << '\n';
  }
  out.close();
}
}  // namespace phase2_ledger
