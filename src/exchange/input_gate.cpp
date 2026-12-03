/*
 * Copyright 2026, Sirius Contributors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "exchange/input_gate.hpp"

#include "exchange/exchange_service.hpp"
#include "log/logging.hpp"
#include "op/scan/sirius_physical_dynamic_filter.hpp"
#include "op/sirius_physical_exchange_source.hpp"
#include "op/sirius_physical_hash_join.hpp"
#include "sirius/exception.hpp"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <mutex>
#include <optional>
#include <set>
#include <thread>
#include <utility>
#include <vector>

namespace sirius::exchange {
namespace {

/// Exchange `n` of a query carries its rows on stream `n`; its start signal goes the other way
/// on the stream this far above it.
constexpr std::uint64_t gate_stream_offset = std::uint64_t{1} << (query_stream_bits - 1);

stream_id gate_stream(distributed_query_id query, std::uint32_t exchange_id)
{
  return make_stream_id(query, gate_stream_offset + exchange_id);
}

std::vector<worker_t> receiving_workers(op::exchange_spec const& routing, worker_t world_size)
{
  if (routing.routing == op::exchange_spec::mode::gather) { return {routing.target}; }
  if (!routing.targets.empty()) { return routing.targets; }
  std::vector<worker_t> all(world_size);
  for (worker_t r = 0; r < world_size; ++r) {
    all[r] = r;
  }
  return all;
}

/// What a waiting sender hears on the signal stream: an end from each worker that has opened it.
struct opened_by : inbound {
  std::mutex mutex;
  std::condition_variable changed;
  std::set<worker_t> workers;
  std::exception_ptr error;
  std::shared_ptr<probe_filters> filters;

  void on_batch(worker_t from, std::uint64_t, std::shared_ptr<cucascade::data_batch> filter) override
  {
    std::lock_guard lock{mutex};
    if (!filters) { filters = std::make_shared<probe_filters>(); }
    filters->add(from, std::move(filter));
  }
  void on_end(worker_t from) override
  {
    {
      std::lock_guard lock{mutex};
      workers.insert(from);
    }
    changed.notify_all();
  }
  void on_error(std::exception_ptr failure) override
  {
    {
      std::lock_guard lock{mutex};
      if (!error) { error = std::move(failure); }
    }
    changed.notify_all();
  }
};

/// Which inputs of one fragment run have ended. The EXCHANGE_SOURCEs write it from the
/// transport's thread, so it owns nothing that thread must not destroy.
struct ended_inputs {
  std::mutex mutex;
  std::condition_variable changed;
  std::set<std::uint32_t> ids;
  /// By closed input: the joins that have yet to send its senders their filters.
  std::map<std::uint32_t, std::size_t> exports_left;
  bool stop{false};
};

/// How long a closed input waits for its joins' filters once the inputs it opens after have
/// ended. A join that publishes nothing says so; this covers one that is never asked.
constexpr std::chrono::minutes filter_grace{2};

/// The inputs of one fragment run that are still closed, and the thread that opens each when
/// the inputs it waits for have ended: the transport's thread, which reports an end, must not
/// send.
class opener {
 public:
  opener(std::shared_ptr<exchange_service> service, distributed_query_id query)
    : _service(std::move(service)), _query(query)
  {
  }

  ~opener()
  {
    {
      std::lock_guard lock{_ended->mutex};
      _ended->stop = true;
    }
    _ended->changed.notify_all();
    if (_thread.joinable()) { _thread.join(); }
    for (auto const& [exchange_id, after] : _closed) {
      open(exchange_id);
    }
  }

  [[nodiscard]] std::shared_ptr<ended_inputs> const& ended() const noexcept { return _ended; }

  void add(std::uint32_t exchange_id, std::vector<std::uint32_t> after)
  {
    _closed.emplace(exchange_id, std::move(after));
  }

  void start()
  {
    _thread = std::thread([this] {
      std::unique_lock lock{_ended->mutex};
      while (!_ended->stop && !_closed.empty()) {
        std::vector<std::uint32_t> ready;
        auto const now = std::chrono::steady_clock::now();
        std::optional<std::chrono::steady_clock::time_point> next_deadline;
        for (auto const& [exchange_id, after] : _closed) {
          if (!std::ranges::all_of(after, [this](auto id) { return _ended->ids.contains(id); })) {
            continue;
          }
          auto const left = _ended->exports_left.find(exchange_id);
          if (left == _ended->exports_left.end() || left->second == 0) {
            ready.push_back(exchange_id);
            continue;
          }
          auto const deadline = _filters_due.try_emplace(exchange_id, now + filter_grace).first;
          if (now >= deadline->second) {
            SIRIUS_LOG_WARN("Exchange query {}: exchange {} opens without its join's filters",
                            _query,
                            exchange_id);
            ready.push_back(exchange_id);
          } else if (!next_deadline || deadline->second < *next_deadline) {
            next_deadline = deadline->second;
          }
        }
        if (ready.empty()) {
          if (next_deadline) {
            _ended->changed.wait_until(lock, *next_deadline);
          } else {
            _ended->changed.wait(lock);
          }
          continue;
        }
        for (auto const exchange_id : ready) {
          _closed.erase(exchange_id);
        }
        lock.unlock();
        for (auto const exchange_id : ready) {
          open(exchange_id);
        }
        lock.lock();
      }
    });
  }

  /// Every worker hears it: a receiver does not know where its senders run.
  void open(std::uint32_t exchange_id) const noexcept
  {
    try {
      for (worker_t to = 0; to < _service->world_size(); ++to) {
        _service->close(gate_stream(_query, exchange_id), to);
      }
    } catch (std::exception const& e) {
      // The exchange has failed, and the senders hear of that instead.
      SIRIUS_LOG_WARN(
        "Exchange query {}: exchange {} was not opened: {}", _query, exchange_id, e.what());
    } catch (...) {  // NOLINT(bugprone-empty-catch)
    }
  }

 private:
  std::shared_ptr<exchange_service> _service;
  distributed_query_id _query;
  std::shared_ptr<ended_inputs> _ended{std::make_shared<ended_inputs>()};
  /// Read by the thread under the mutex of _ended, and by the destructor after the join.
  std::map<std::uint32_t, std::vector<std::uint32_t>> _closed;
  /// The thread's: when a closed input stops waiting for its joins' filters.
  std::map<std::uint32_t, std::chrono::steady_clock::time_point> _filters_due;
  std::thread _thread;
};

}  // namespace

void validate_input_gates(exec::fragment_spec const& spec)
{
  std::set<std::uint32_t> exchange_ids;
  for (auto const& [id, input] : spec.inputs) {
    if (input.exchange) { exchange_ids.insert(input.exchange->exchange_id); }
  }
  auto const check_width = [](std::uint32_t exchange_id) {
    if (exchange_id >= gate_stream_offset) {
      throw sirius::invalid_input_exception(
        "streaming_fragment: exchange {} is too wide for a start signal; the limit is {}",
        exchange_id,
        gate_stream_offset);
    }
  };
  if (spec.exchange_output && spec.exchange_output->waits_for_receivers) {
    check_width(spec.exchange_output->exchange_id);
  }
  for (auto const& [id, input] : spec.inputs) {
    if (!input.exchange || !input.exchange->opens_after) { continue; }
    check_width(input.exchange->exchange_id);
    for (auto const after : *input.exchange->opens_after) {
      if (after == input.exchange->exchange_id || !exchange_ids.contains(after)) {
        throw sirius::invalid_input_exception(
          "streaming_fragment: exchange input {} opens after exchange {}, which is not another "
          "exchange input of the fragment",
          input.exchange->exchange_id,
          after);
      }
    }
  }
}

std::shared_ptr<probe_filters> wait_for_receivers(exec::fragment_spec const& spec)
{
  if (!spec.exchange_output || !spec.exchange_output->waits_for_receivers) { return nullptr; }
  auto& service     = *spec.edges->service;
  auto const stream = gate_stream(spec.edges->query, spec.exchange_output->exchange_id);
  auto const workers  = receiving_workers(spec.exchange_output->routing, service.world_size());
  auto const opened = std::make_shared<opened_by>();
  service.attach(stream, opened);
  struct detach {
    exchange_service& service;
    stream_id stream;
    ~detach() { service.detach(stream); }
  } const detached{service, stream};
  std::unique_lock lock{opened->mutex};
  opened->changed.wait(lock, [&] {
    return opened->error ||
           std::ranges::all_of(workers, [&](auto worker) { return opened->workers.contains(worker); });
  });
  if (opened->error) { std::rethrow_exception(opened->error); }
  return opened->filters;
}

std::multimap<std::uint32_t, std::shared_ptr<probe_filter_export>> export_probe_filters(
  op::sirius_physical_operator& plan_root,
  exec::fragment_spec const& spec,
  std::map<std::uint32_t, op::sirius_physical_exchange_source*> const& sources,
  cucascade::memory::memory_space& gpu)
{
  std::multimap<std::uint32_t, std::shared_ptr<probe_filter_export>> exports;
  if (!spec.edges) { return exports; }
  std::set<std::uint32_t> closed;
  for (auto const& [id, input] : spec.inputs) {
    if (input.exchange && input.exchange->opens_after && !input.exchange->opens_after->empty()) {
      closed.insert(input.exchange->exchange_id);
    }
  }
  if (closed.empty()) { return exports; }

  // The filter channel of the DYNAMIC_FILTER right above each closed input's source.
  std::map<op::sirius_dynamic_filter_set const*, std::uint32_t> channels;
  std::vector<op::sirius_physical_hash_join*> joins;
  std::vector<op::sirius_physical_operator*> pending{&plan_root};
  while (!pending.empty()) {
    auto* node = pending.back();
    pending.pop_back();
    if (node->type == op::SiriusPhysicalOperatorType::HASH_JOIN) {
      joins.push_back(&node->Cast<op::sirius_physical_hash_join>());
    }
    if (node->type == op::SiriusPhysicalOperatorType::DYNAMIC_FILTER && !node->children.empty()) {
      for (auto const exchange_id : closed) {
        if (static_cast<op::sirius_physical_operator*>(sources.at(exchange_id)) ==
            node->children[0].get()) {
          auto const& consumer = node->Cast<op::scan::sirius_physical_dynamic_filter>().consumer();
          if (consumer) { channels.emplace(consumer->channel().get(), exchange_id); }
        }
      }
    }
    for (auto const& child : node->children) {
      pending.push_back(child.get());
    }
  }

  for (auto* join : joins) {
    // Inner joins only: an outer, semi or anti join may publish at another point of its run, and
    // the input would wait for a filter that never comes.
    if (join->join_type != duckdb::JoinType::INNER || !join->publishes_dynamic_filters()) {
      continue;
    }
    auto const& plan = join->dynamic_filter_plan();
    for (auto const& target : plan.probe_targets()) {
      auto const channel = channels.find(target.filter_set.get());
      if (channel == channels.end()) { continue; }
      std::vector<std::optional<cudf::size_type>> columns(plan.admitted_keys().size());
      for (auto const& binding : target.key_bindings) {
        // A NULL-safe key keeps NULL probe rows, which a Bloom alone would drop.
        if (plan.admitted_keys()[binding.admitted_key_index].preserve_nulls) { continue; }
        columns[binding.admitted_key_index] =
          static_cast<cudf::size_type>(binding.channel_push_ordinal);
      }
      auto exported =
        std::make_shared<probe_filter_export>(spec.edges->service,
                                              gate_stream(spec.edges->query, channel->second),
                                              std::move(columns),
                                              gpu);
      // What crosses the exchange is a Bloom, and one for a build of billions of keys is worth
      // more than the standalone cap allows.
      auto policy                    = plan.policy();
      policy.bloom_only              = true;
      policy.max_bloom_bytes_per_gpu = std::uint64_t{7} << 30;
      join->dynamic_filter_session().set_cross_worker_merge(exported, policy);
      // A join that publishes nothing leaves the merge when its build ends, and the input opens.
      join->children[1]->add_finalize_listener(
        [&session = join->dynamic_filter_session()] { session.finish_input(); });
      exports.emplace(channel->second, std::move(exported));
      break;
    }
  }
  return exports;
}

std::shared_ptr<void> open_inputs(
  exec::fragment_spec const& spec,
  std::map<std::uint32_t, op::sirius_physical_exchange_source*> const& sources,
  std::multimap<std::uint32_t, std::shared_ptr<probe_filter_export>> const& exports)
{
  if (!spec.edges) { return nullptr; }
  auto opening = std::make_shared<opener>(spec.edges->service, spec.edges->query);
  std::set<std::uint32_t> awaited;
  bool waits = false;
  for (auto const& [id, input] : spec.inputs) {
    if (!input.exchange || !input.exchange->opens_after) { continue; }
    if (input.exchange->opens_after->empty()) {
      opening->open(input.exchange->exchange_id);
      continue;
    }
    waits = true;
    opening->add(input.exchange->exchange_id, *input.exchange->opens_after);
    awaited.insert(input.exchange->opens_after->begin(), input.exchange->opens_after->end());
  }
  if (!waits) { return nullptr; }
  for (auto const& [exchange_id, exported] : exports) {
    {
      std::lock_guard lock{opening->ended()->mutex};
      ++opening->ended()->exports_left[exchange_id];
    }
    exported->on_done([ended = opening->ended(), exchange_id = exchange_id] {
      {
        std::lock_guard lock{ended->mutex};
        --ended->exports_left[exchange_id];
      }
      ended->changed.notify_all();
    });
  }
  for (auto const exchange_id : awaited) {
    sources.at(exchange_id)->on_all_ended([ended = opening->ended(), exchange_id] {
      {
        std::lock_guard lock{ended->mutex};
        ended->ids.insert(exchange_id);
      }
      ended->changed.notify_all();
    });
  }
  opening->start();
  return opening;
}

}  // namespace sirius::exchange
