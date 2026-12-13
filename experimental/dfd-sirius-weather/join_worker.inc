// TPA2 is a postorder program. Exchanges are the only instructions that
// materialize a Plan; their source schema comes directly from the producer.
DataType join_type_of(char tag)
{
  switch (tag) {
    case 'i': return DataType::int64;
    case 'j': return DataType::int32;
    case 'f': return DataType::float64;
    case 's': return DataType::string;
    case 'd': return DataType::date32;
    default: throw std::runtime_error("unknown field type");
  }
}

void Work::build_joins(Frame& in, uint32_t rank)
{
  bindings.execution_id = in.text();
  check(in.read() == rank && rank < 4, "wrong rank");
  std::vector<PlanNode> stack;
  std::vector<Measure> finals;
  std::vector<std::size_t> groups;
  std::vector<AggregateState> states;
  auto pop = [&]() {
    check(!stack.empty(), "missing operator input");
    auto value = stack.back();
    stack.pop_back();
    return value;
  };
  auto keys = [&]() {
    std::vector<std::size_t> result;
    for (auto n = in.read(); n; --n)
      result.push_back(in.read());
    return result;
  };
  while (!in.done()) {
    char op = in.read<char>();
    if (op == 'L') {
      auto table = in.text();
      std::vector<Field> fields;
      for (auto n = in.read(); n; --n)
        fields.push_back({in.text(), join_type_of(in.read<char>()), in.read<uint8_t>() != 0});
      std::vector<ScanSplit> splits;
      uint64_t bytes = 0;
      for (auto n = in.read(); n; --n) {
        splits.push_back({in.text(), in.read<uint64_t>(), in.read<uint64_t>()});
        bytes += splits.back().length;
      }
      std::cout << "scan=" << table << " splits=" << splits.size() << " assigned_bytes=" << bytes
                << '\n';
      stack.push_back(
        checked(PlanNode::scan_parquet_splits(table, splits, checked(Schema::create(fields)))));
      continue;
    }
    auto input = pop();
    switch (op) {
      case 'Z': {
        check(stack.empty() && in.done() && plans.empty(), "scan control must be standalone");
        Measure count[] = {{AggregateFunction::count_star, 0, "rows_read"}};
        auto partial    = checked(input.aggregate(AggregatePhase::partial, {}, count));
        Port edge{1, PartitionScheme::single, {}, {}, 1, 4, {{AggregateFunction::count_star}}};
        bindings.edge_ranks[1] = {0};
        plans.push_back(checked(Plan::from_root(checked(partial.exchange_sink(edge)))));
        if (rank == 0) {
          auto source = checked(PlanNode::exchange_source(partial.schema(), edge, 0));
          auto rows   = checked(source.aggregate(AggregatePhase::final, {}, count));
          plans.push_back(checked(Plan::from_root(checked(rows.output("result")))));
          validate_pair(plans.front(), plans.back());
          output = true;
        }
        return;
      }
      case 'F': stack.push_back(checked(input.filter(ExprProgram(in).bind(input)))); break;
      case 'P': {
        std::vector<NamedExpression> columns;
        for (auto n = in.read(); n; --n)
          columns.push_back({in.text(), ExprProgram(in).bind(input)});
        stack.push_back(checked(input.project(columns)));
        break;
      }
      case 'R': {
        auto id = in.read(), key = in.read();
        char wait = in.read<char>();
        check(wait == 'B' || wait == 'N', "bad filter wait policy");
        stack.push_back(checked(input.runtime_filter_source(
          id, key, wait == 'B' ? FilterWait::build : FilterWait::never)));
        break;
      }
      case 'J': {
        // Probe is emitted first, then build. All key positions refer to
        // their own child, before DataFusion's output projection.
        auto probe      = pop();
        auto probe_keys = keys(), build_keys = keys();
        check(!probe_keys.empty() && probe_keys.size() == build_keys.size(), "unmatched join keys");
        auto id = in.read();
        if (id) {
          auto merge = in.read();
          auto rows  = in.read<uint64_t>();
          input      = checked(input.runtime_filter_sink(id, build_keys[0]));
          if (merge) {
            check(rows > 0, "filter merge needs a global build size");
            input = checked(input.runtime_filter_sink_merge({merge, 4, rows}));
          }
        }
        stack.push_back(checked(
          probe.hash_join(input, JoinType::inner, JoinBuildSide::right, probe_keys, build_keys)));
        break;
      }
      case 'A':
      case 'U': {
        check(states.empty(), "nested partial state");
        std::vector<Measure> measures;
        groups.clear();
        for (auto n = in.read(); n; --n)
          groups.push_back(groups.size());
        for (auto n = in.read(); n; --n) {
          auto name = in.text();
          auto type = join_type_of(in.read<char>());
          measures.push_back({AggregateFunction::sum, groups.size() + measures.size(), name});
          if (op == 'A') states.push_back({AggregateFunction::sum, type});
        }
        if (op == 'A') finals = measures;
        stack.push_back(checked(input.aggregate(
          op == 'A' ? AggregatePhase::partial : AggregatePhase::single, groups, measures)));
        break;
      }
      case 'D':
        check(!states.empty(), "no partials to merge");
        stack.push_back(checked(input.aggregate(AggregatePhase::final, groups, finals)));
        states.clear();
        break;
      case 'X': {
        char scheme = in.read<char>();
        auto id     = in.read();
        auto cols   = keys();
        bool single = scheme == 'G';
        check(id < 1000 && !bindings.edge_ranks.contains(id), "invalid edge id");
        check((scheme == 'H' && !cols.empty()) || ((scheme == 'B' || single) && cols.empty()),
              "invalid exchange");
        Port port{id, PartitionScheme::single, {}, {}, single ? 1U : 4U, 4, states};
        if (scheme == 'B') port.scheme = PartitionScheme::broadcast;
        if (scheme == 'H') {
          port.scheme = PartitionScheme::hash;
          port.hash   = HashFunction::murmur3;
          port.keys   = cols;
        }
        for (uint32_t i = 0; i < port.partition_count; ++i)
          bindings.edge_ranks[id].push_back(i);
        plans.push_back(checked(Plan::from_root(checked(input.exchange_sink(port)))));
        if (single && rank != 0) {
          check(stack.empty() && in.done(), "non-root received work after gather");
          return;
        }
        auto source = checked(PlanNode::exchange_source(input.schema(), port, rank));
        validate_pair(plans.back(), checked(Plan::from_root(source)));
        stack.push_back(source);
        break;
      }
      case 'T': {
        auto limit = in.read();
        std::vector<SortKey> order;
        for (auto n = in.read(); n; --n)
          order.push_back({in.read(), in.read<uint8_t>() != 0, in.read<uint8_t>() != 0});
        stack.push_back(limit ? checked(input.top_n(limit, order)) : checked(input.sort(order)));
        break;
      }
      case 'O':
        check(rank == 0 && stack.empty() && states.empty() && in.done(), "wrong output owner");
        plans.push_back(checked(Plan::from_root(checked(input.output("result")))));
        output = true;
        break;
      default: throw std::runtime_error("invalid graph instruction");
    }
  }
  check(output, "no output plan");
}
