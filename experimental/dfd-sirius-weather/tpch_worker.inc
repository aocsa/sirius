// TPA1 is a prefix expression program over a single lineitem scan. Decode
// the program once, then bind its column references to the correct plan node.
struct ExprProgram {
  char op;
  uint32_t index{};
  double literal{};
  int64_t integer{};
  std::string text;
  std::vector<ExprProgram> args;
  explicit ExprProgram(Frame& in, unsigned depth = 0) : op(in.read<char>())
  {
    check(depth < 64, "expression too deep");
    switch (op) {
      case 'c': index = in.read(); break;
      case 'd': literal = in.read<int32_t>(); break;
      case 'f': literal = in.read<double>(); break;
      case 's': text = in.text(); break;
      case 'i': integer = in.read<int64_t>(); break;
      default:
        check(std::string_view("&<>LG+-*|=!?").contains(op), "bad expression");
        args.emplace_back(in, depth + 1);
        args.emplace_back(in, depth + 1);
        if (op == '?') args.emplace_back(in, depth + 1);
    }
  }
  Expression bind(const PlanNode& rows) const
  {
    if (op == 'c') return checked(rows.column(index));
    if (op == 'd') return checked(Expression::literal_date32(static_cast<int32_t>(literal)));
    if (op == 'f') return checked(Expression::literal_float64(literal));
    if (op == 's') return checked(Expression::literal_string(text));
    if (op == 'i') return checked(Expression::literal_int64(integer));
    auto left = args[0].bind(rows), right = args[1].bind(rows);
    switch (op) {
      case '&': return checked(left.and_(right));
      case '|': return checked(left.or_(right));
      case '=': return checked(left.compare(Comparison::equal, right));
      case '!': return checked(left.compare(Comparison::not_equal, right));
      case '?': return checked(left.case_(right, args[2].bind(rows)));
      case '*': return checked(left.mul(right));
      case '+': return checked(left.add(right));
      case '-': return checked(left.sub(right));
      case '<': return checked(left.compare(Comparison::less, right));
      case '>': return checked(left.compare(Comparison::greater, right));
      case 'L': return checked(left.compare(Comparison::less_equal, right));
      case 'G': return checked(left.compare(Comparison::greater_equal, right));
      default: throw std::runtime_error("invalid operator");
    }
  }
};

void Work::build_tpch(Frame& in, uint32_t rank)
{
  std::vector<SortKey> order;
  for (auto n = in.read(); n; --n)
    order.push_back({in.read(), in.read<uint8_t>() != 0, in.read<uint8_t>() != 0});
  bindings.execution_id = in.text();
  const auto first = in.read(), second = in.read(), width = in.read();
  check(width <= 4 && (width > 1) == (second != 0) && first != second, "bad stage widths");
  std::vector<Field> fields;
  for (auto n = in.read(); n; --n) {
    auto name = in.text();
    auto tag  = in.read<char>();
    check(tag == 's' || tag == 'd' || tag == 'f', "unsupported scan type");
    fields.push_back({name,
                      tag == 's'   ? DataType::string
                      : tag == 'd' ? DataType::date32
                                   : DataType::float64,
                      in.read<uint8_t>() != 0});
  }
  ExprProgram predicate(in);
  std::vector<std::pair<std::string, ExprProgram>> expressions;
  std::vector<std::size_t> keys;
  auto groups = in.read();
  check((groups > 0) == (width > 0), "inconsistent grouping");
  for (uint32_t i = 0; i < groups; i++) {
    auto name = in.text();
    keys.push_back(i);
    expressions.emplace_back(name, ExprProgram(in));
  }
  Port edge{first, PartitionScheme::single, {}, {}, 1, 4};
  if (width) {
    edge.scheme          = PartitionScheme::hash;
    edge.hash            = HashFunction::murmur3;
    edge.partition_count = width;
    edge.keys            = keys;
  }
  for (uint32_t i = 0; i < edge.partition_count; ++i)
    bindings.edge_ranks[first].push_back(i);
  if (second) bindings.edge_ranks[second] = {0};
  std::vector<Measure> local, merge;
  std::size_t state = groups;
  for (auto n = in.read(); n; --n) {
    auto name = in.text();
    auto tag  = in.read<char>();
    check(tag == 'C' || tag == 'A' || tag == 'S', "unsupported aggregate");
    auto fn = tag == 'C'   ? AggregateFunction::count_star
              : tag == 'A' ? AggregateFunction::avg
                           : AggregateFunction::sum;
    local.push_back({fn, tag == 'C' ? 0 : expressions.size(), name});
    merge.push_back({fn, state, name});
    if (tag == 'C')
      edge.states.push_back({fn});
    else {
      expressions.emplace_back("_arg" + std::to_string(expressions.size()), ExprProgram(in));
      edge.states.push_back({fn, DataType::float64});
    }
    // AVG crosses the wire as sum and count, never an average of local averages.
    state += tag == 'A' ? 2 : 1;
  }
  check(in.read() == rank, "rank mismatch");
  std::vector<ScanSplit> splits;
  for (auto n = in.read(); n; --n)
    splits.push_back({in.text(), in.read<uint64_t>(), in.read<uint64_t>()});
  auto scan =
    checked(PlanNode::scan_parquet_splits("lineitem", splits, checked(Schema::create(fields))));
  auto filtered = checked(scan.filter(predicate.bind(scan)));
  std::vector<NamedExpression> projected;
  for (const auto& [name, expr] : expressions)
    projected.push_back({name, expr.bind(filtered)});
  auto project = checked(filtered.project(projected));
  auto partial = checked(project.aggregate(AggregatePhase::partial, keys, local));
  check(partial.schema().size() == state, "partial state width mismatch");
  plans.push_back(checked(Plan::from_root(checked(partial.exchange_sink(edge)))));
  if (rank >= edge.partition_count) return;

  auto source = checked(PlanNode::exchange_source(partial.schema(), edge, rank));
  auto result = checked(source.aggregate(AggregatePhase::final, keys, merge));
  if (second) {
    Port gather{second, PartitionScheme::single, {}, {}, 1, width};
    plans.push_back(checked(Plan::from_root(checked(result.exchange_sink(gather)))));
    validate_pair(plans[0], plans[1]);
    if (rank != 0) return;
    result = checked(PlanNode::exchange_source(result.schema(), gather, 0));
  }
  if (!order.empty()) result = checked(result.sort(order));
  plans.push_back(checked(Plan::from_root(checked(result.output("result")))));
  validate_pair(plans[plans.size() - 2], plans.back());
  output = true;
}
