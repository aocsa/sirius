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

#include "creator/task_creator.hpp"
#include "exchange/exchange_service.hpp"
#include "exec/query_lifecycle_registry.hpp"
#include "log/logging.hpp"
#include "op/scan/sirius_gpu_scan_operator.hpp"
#include "op/sirius_physical_exchange_source.hpp"
#include "pipeline/sirius_pipeline.hpp"
#include "sirius/exception.hpp"

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <exception>
#include <mutex>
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

  void on_batch(worker_t, std::uint64_t, std::shared_ptr<cucascade::data_batch>) override {}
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
  bool stop{false};
};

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
    for (auto const& scan : _held) {
      scan.release();
    }
  }

  [[nodiscard]] std::shared_ptr<ended_inputs> const& ended() const noexcept { return _ended; }

  void add(std::uint32_t exchange_id, std::vector<std::uint32_t> after)
  {
    _closed.emplace(exchange_id, std::move(after));
  }

  void add(held_scan scan) { _held.push_back(std::move(scan)); }

  void start()
  {
    _thread = std::thread([this] {
      std::unique_lock lock{_ended->mutex};
      auto const have_ended = [this](std::vector<std::uint32_t> const& after) {
        return std::ranges::all_of(after, [this](auto id) { return _ended->ids.contains(id); });
      };
      while (!_ended->stop && (!_closed.empty() || !_held.empty())) {
        std::vector<std::uint32_t> ready;
        for (auto const& [exchange_id, after] : _closed) {
          if (have_ended(after)) { ready.push_back(exchange_id); }
        }
        std::vector<held_scan> released;
        for (auto scan = _held.begin(); scan != _held.end();) {
          if (have_ended(scan->after)) {
            released.push_back(std::move(*scan));
            scan = _held.erase(scan);
          } else {
            ++scan;
          }
        }
        if (ready.empty() && released.empty()) {
          _ended->changed.wait(lock);
          continue;
        }
        for (auto const exchange_id : ready) {
          _closed.erase(exchange_id);
        }
        lock.unlock();
        for (auto const& scan : released) {
          scan.release();
        }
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
  /// As _closed.
  std::vector<held_scan> _held;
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

void wait_for_receivers(exec::fragment_spec const& spec)
{
  if (!spec.exchange_output || !spec.exchange_output->waits_for_receivers) { return; }
  auto& service      = *spec.edges->service;
  auto const stream  = gate_stream(spec.edges->query, spec.exchange_output->exchange_id);
  auto const workers = receiving_workers(spec.exchange_output->routing, service.world_size());
  auto const opened  = std::make_shared<opened_by>();
  service.attach(stream, opened);
  struct detach {
    exchange_service& service;
    stream_id stream;
    ~detach() { service.detach(stream); }
  } const detached{service, stream};
  std::unique_lock lock{opened->mutex};
  opened->changed.wait(lock, [&] {
    return opened->error || std::ranges::all_of(workers, [&](auto worker) {
             return opened->workers.contains(worker);
           });
  });
  if (opened->error) { std::rethrow_exception(opened->error); }
}

std::vector<held_scan> hold_probe_scans(
  op::sirius_physical_operator& plan_root,
  exec::fragment_spec const& spec,
  std::map<std::uint32_t, op::sirius_physical_exchange_source*> const& sources,
  exec::query_lifecycle_registry& lifecycle)
{
  std::vector<held_scan> held;
  if (!spec.edges || !spec.edges->holds_probe_scans) { return held; }
  std::map<op::sirius_physical_operator const*, std::uint32_t> exchange_of;
  for (auto const& [exchange_id, source] : sources) {
    exchange_of.emplace(source, exchange_id);
  }
  auto const exchanges_under = [&](op::sirius_physical_operator& subtree) {
    std::vector<std::uint32_t> ids;
    std::vector<op::sirius_physical_operator*> pending{&subtree};
    while (!pending.empty()) {
      auto* node = pending.back();
      pending.pop_back();
      if (auto const found = exchange_of.find(node); found != exchange_of.end()) {
        ids.push_back(found->second);
      }
      for (auto const& child : node->children) {
        pending.push_back(child.get());
      }
    }
    return ids;
  };

  // Each entry is a subtree to walk down its joins' probe sides, with no build above it yet.
  std::vector<op::sirius_physical_operator*> roots{&plan_root};
  while (!roots.empty()) {
    auto* node = roots.back();
    roots.pop_back();
    std::vector<std::uint32_t> builds;
    while (node != nullptr) {
      if (node->type == op::SiriusPhysicalOperatorType::HASH_JOIN && node->children.size() == 2) {
        auto const under = exchanges_under(*node->children[1]);
        builds.insert(builds.end(), under.begin(), under.end());
        roots.push_back(node->children[1].get());
        node = node->children[0].get();
      } else if (node->type == op::SiriusPhysicalOperatorType::GPU_SCAN) {
        if (!builds.empty()) {
          auto flag  = std::make_shared<std::atomic<bool>>(true);
          auto* scan = &node->Cast<op::scan::sirius_gpu_scan_operator>();
          scan->hold_start_while(flag);
          SIRIUS_LOG_INFO("Exchange query {}: a probe scan waits for {} exchange input(s) to end",
                          spec.edges->query,
                          builds.size());
          held.push_back({std::move(builds), [flag, scan, &lifecycle] {
                            if (!flag->exchange(false, std::memory_order_acq_rel)) { return; }
                            auto const pipeline = scan->get_pipeline();
                            if (!pipeline) { return; }
                            // The plan may be on its way out: schedule it only under a lease.
                            auto const lease = lifecycle.try_acquire_work(pipeline->get_query_id());
                            if (!lease) { return; }
                            auto* creator = pipeline->get_task_creator();
                            auto head     = pipeline->get_source();
                            if (creator != nullptr && head) { creator->schedule(head.get()); }
                          }});
        }
        node = nullptr;
      } else if (node->children.size() == 1) {
        node = node->children[0].get();
      } else {
        for (auto const& child : node->children) {
          roots.push_back(child.get());
        }
        node = nullptr;
      }
    }
  }
  return held;
}

std::shared_ptr<void> open_inputs(
  exec::fragment_spec const& spec,
  std::map<std::uint32_t, op::sirius_physical_exchange_source*> const& sources,
  std::vector<held_scan> const& scans)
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
  for (auto const& scan : scans) {
    waits = true;
    opening->add(scan);
    awaited.insert(scan.after.begin(), scan.after.end());
  }
  if (!waits) { return nullptr; }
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
