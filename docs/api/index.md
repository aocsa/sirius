# Sirius C++ API

Sirius is a GPU-native analytics engine. This reference documents its public C++
API.

## Getting started

New fallible public C++ operations report errors through
`std::expected<T, sirius::Error>`. Factory methods return allocation failures as
`ErrorCode::allocation_failure`; the default constructors of the builders and of the
object-store registry may throw.
Constructing an argument, such as a filesystem path, can also throw before entering a factory.
The public API therefore requires C++23 and standard-library support for
`std::expected`; the object-store builder and registry also use its monadic operations
(`__cpp_lib_expected >= 202211L`).

- @ref sirius::Context "Engine context" owns an initialized engine. Only one active context per process is supported.
- @ref sirius::ContextConfigBuilder "Configuration builder" assembles settings from defaults or YAML.
- @ref sirius::ContextConfig "Context configuration" holds an immutable, validated configuration.
- @ref sirius::ObjectStoreConfigBuilder "Object-store configuration builder" assembles the settings of one object store.
- @ref sirius::ObjectStoreConfig "Object-store configuration" holds an immutable, validated set of those settings.
- @ref sirius::ObjectStoreRegistry "Object-store registry" maps URI prefixes to object-store configurations.
- @ref sirius::Plan "Physical plans" describe typed scans, filters and aggregates without
  creating a context.
- @ref sirius::Error "Errors" describe failures returned by the API.

The API is under active development. These pages describe the headers on the
repository's default branch; they do not promise ABI stability.

## Construct a physical plan {#cpp_plan_construction}

This example describes a Parquet scan and a filter on its first column. The caller supplies
the schema for the local file or S3 object. Construction does not open the source or initialize a GPU.

```cpp
#include <sirius/plan/plan.hpp>

std::expected<sirius::Plan, sirius::Error> make_plan()
{
  using namespace sirius;
  Field fields[] = {{"id", DataType::int64, false}};
  auto schema = Schema::create(fields);
  if (!schema) return std::unexpected(schema.error());
  auto scan = PlanNode::scan_parquet("data.parquet", *schema);
  if (!scan) return std::unexpected(scan.error());
  auto id = scan->column(0);
  if (!id) return std::unexpected(id.error());
  auto ten = Expression::literal_int64(10);
  if (!ten) return std::unexpected(ten.error());
  auto predicate = id->compare(Comparison::greater, *ten);
  if (!predicate) return std::unexpected(predicate.error());
  auto filtered = scan->filter(*predicate);
  if (!filtered) return std::unexpected(filtered.error());
  return Plan::from_root(*filtered);
}
```

If the caller already has a serialized Substrait protobuf plan, pass its bytes to
sirius::Plan::from_substrait(). The factory returns an owned plan that can be
inspected with `root()` or `describe()` before creating a context. It supports
one local Parquet scan with nullable i64 columns and comparison filters. Set both
byte-range fields (`start` and `length`) to zero for a whole-file scan.

`Expression::not_()` is the opposite of a Boolean expression: over a `like` call, a NOT LIKE.
`Expression::cast()` gives an Int32 or an Int64 expression as a Float64, to compare it with one.
`Expression::call()` calls a builtin function by name: `like`, `year` or `substring`. The
pattern of a `like` and the start and length of a `substring` are literals. A `substring` call
gives the characters of a String expression from a start, where the first character is 1, for a
length: the first two of a phone number are its country code.

An aggregate with keys and no measure gives the distinct keys, in any phase. A measure is a count of rows, a
sum, an average, or with `AggregateFunction::min` and `AggregateFunction::max` the least and the
greatest value of an Int64 or Float64 column. `AggregateFunction::count` counts the values of
such a column that are not NULL: over a `case_()` whose other choice is
`Expression::literal_null()`, the rows that meet a condition.

`PlanNode::project()` computes one named column per expression for each row of a node.
`PlanNode::sort()` orders the rows of a node by its keys, the first key most significant, and
`PlanNode::top_n()` keeps the first rows of that order, up to a limit. Both keep the node's
columns.

`PlanNode::hash_join()` joins a node, the left input, with another, the right input, on equal
keys. It is an inner join, or with `JoinType::left_semi` a left semi join: each left row that
has a match, one time, with left's columns only. With `JoinType::left` it is a left outer
join: each left row with each of its matches, or one time with NULL right columns if it has
none. Right's columns are nullable in its output, and `Expression::is_null()` tells the rows
without a match. With `JoinType::right_semi` it is a right semi join: each right row that has a
match in left, one time, with right's columns only. With `JoinType::null_aware_left_anti` it is
SQL's NOT IN: each left row that has no match, with left's columns only, but no row at all if a
right key is NULL, and no left row whose key is NULL unless right has no row. It has one key,
and it must read every row of right, not a part of them. With
`JoinType::right_anti` it is a right anti join: each right row that has no match in left, with
right's columns only. With `JoinType::right` it is a right outer join: each right row with each
of its matches, or one time with NULL left columns if it has none; left's columns are nullable
in its output.

A `JoinBuildSide` names the input whose rows a join holds, a hash join in its hash table, while
it reads the other: `JoinBuildSide::left`, `JoinBuildSide::right`, or `JoinBuildSide::auto_`,
which leaves the choice to preparation. It changes neither the rows nor the columns of a join,
and every join type takes each of the three. `PlanNode::input()` gives the left input of a
join, `PlanNode::right_input()` its right input and `PlanNode::join_build_side()` the stated
side.

`PlanNode::nested_loop_join()` is an inner nested-loop join: each row of a node, the left
input, with each row of the right input, with left's columns, then right's. It states a build
side and no condition. A condition on the pairs is a `filter()` of the join, whose predicate
reads the columns of both inputs: a HAVING against a scalar subquery is the groups, each paired
with the subquery's one row, under a filter. The join must read every row of the input it
holds, not a part of them.

Five methods state what an engine may do with a node, and each returns the node with that
statement. `PlanNode::scan_predicate()` gives a split scan a predicate that the scan applies
itself. `PlanNode::having()` states the HAVING of the query on a partial aggregate, which may
then leave out a group it has whole. `PlanNode::hash_join_count()` is a hash join that returns
each right key with the count of the left rows that match it. `PlanNode::shared()` states that
several exchange sources of a process read one partition of an edge. And
`PlanNode::runtime_filter_sink_merge()` has a runtime filter sink merge its filter across the
processes of an execution, as a `FilterMerge` states.

## More documentation

- [Build and development guide](https://github.com/sirius-db/sirius/blob/main/docs/DEVELOPMENT.md)
- [Engine architecture](https://github.com/sirius-db/sirius/tree/main/docs/super-sirius)
- [Sirius on GitHub](https://github.com/sirius-db/sirius)

## Binary compatibility

The C++ configuration, context, plan, and object-store classes are header-only wrappers over
the public C ABI.
Their standard-library objects are created and destroyed by the application's
C++ toolchain. Link `sirius::sirius` (or `sirius::sirius_static`) and enable C++23
on your target:

```cmake
target_link_libraries(my_app PRIVATE sirius::sirius)
target_compile_features(my_app PRIVATE cxx_std_23)
```
