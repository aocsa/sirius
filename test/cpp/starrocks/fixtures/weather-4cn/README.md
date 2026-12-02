# weather-4cn

The 7 fragment instances a StarRocks 4.1.3 FE sent to 4 Sirius CNs for one `GROUP BY` over
Parquet files. `experimental/starrocks/integration/weather-4cn.sh` recorded them and wrote this
file. Run the script again to record them again.

## Query

```sql
SET parallel_exchange_instance_num = 2;
SELECT RainToday, count(*) FROM FILES("path" = "file:///tmp/aocsa-plans/big/part-*.parquet", "format" = "parquet") GROUP BY RainToday;
```

Every other session variable had the FE's default. `/tmp/aocsa-plans/big/part-*.parquet` matches 4 files.

## Instances

"FE instance" is the number before the dash in the scheduler's `INSTANCE(3-F00#0)`, which the
fragment carries as `backend_num`. Each CN is one `sirius-starrocks-cn` process on 127.0.0.1.

| fixture | FE instance | fragment instance id | CN | BE id | heartbeat port | brpc port |
|---|---|---|---|---|---|---|
| `gather.bin` | 0 | `01a233c9-b718-7221-87e0-a4f64225fd6a` | cn1 | 10002 | 9150 | 8160 |
| `merge-0.bin` | 1 | `01a233c9-b718-7221-87e0-a4f64225fd6b` | cn2 | 10004 | 9250 | 8260 |
| `merge-1.bin` | 2 | `01a233c9-b718-7221-87e0-a4f64225fd6c` | cn1 | 10002 | 9150 | 8160 |
| `leaf-0.bin` | 3 | `01a233c9-b718-7221-87e0-a4f64225fd6d` | cn3 | 10001 | 9350 | 8360 |
| `leaf-1.bin` | 4 | `01a233c9-b718-7221-87e0-a4f64225fd6e` | cn1 | 10002 | 9150 | 8160 |
| `leaf-2.bin` | 5 | `01a233c9-b718-7221-87e0-a4f64225fd6f` | cn0 | 10003 | 9050 | 8060 |
| `leaf-3.bin` | 6 | `01a233c9-b718-7221-87e0-a4f64225fd70` | cn2 | 10004 | 9250 | 8260 |

## EXPLAIN SCHEDULER

`EXPLAIN SCHEDULER` plans the query again. The BE it shows for a merge or gather instance can
differ from the BE that received the instance in the table above.

```
PLAN FRAGMENT 0(F02)
  DOP: 64
  INSTANCES
    INSTANCE(0-F02#0)
      BE: 10001

PLAN FRAGMENT 1(F01)
  DOP: 64
  INSTANCES
    INSTANCE(1-F01#0)
      DESTINATIONS: 0-F02#0
      BE: 10003
    INSTANCE(2-F01#1)
      DESTINATIONS: 0-F02#0
      BE: 10004

PLAN FRAGMENT 2(F00)
  DOP: 64
  INSTANCES
    INSTANCE(3-F00#0)
      DESTINATIONS: 1-F01#0,2-F01#1
      BE: 10001
      SCAN RANGES
        0:FileScanNode
          1. <PLACEHOLDER>
          2. <PLACEHOLDER>
          3. <PLACEHOLDER>
          4. <PLACEHOLDER>
          5. <PLACEHOLDER>
          6. <PLACEHOLDER>
          7. <PLACEHOLDER>
    INSTANCE(4-F00#1)
      DESTINATIONS: 1-F01#0,2-F01#1
      BE: 10002
      SCAN RANGES
        0:FileScanNode
          1. <PLACEHOLDER>
          2. <PLACEHOLDER>
          3. <PLACEHOLDER>
          4. <PLACEHOLDER>
          5. <PLACEHOLDER>
          6. <PLACEHOLDER>
          7. <PLACEHOLDER>
          8. <PLACEHOLDER>
    INSTANCE(5-F00#2)
      DESTINATIONS: 1-F01#0,2-F01#1
      BE: 10003
      SCAN RANGES
        0:FileScanNode
          1. <PLACEHOLDER>
          2. <PLACEHOLDER>
          3. <PLACEHOLDER>
          4. <PLACEHOLDER>
          5. <PLACEHOLDER>
          6. <PLACEHOLDER>
          7. <PLACEHOLDER>
          8. <PLACEHOLDER>
    INSTANCE(6-F00#3)
      DESTINATIONS: 1-F01#0,2-F01#1
      BE: 10004
      SCAN RANGES
        0:FileScanNode
          1. <PLACEHOLDER>
          2. <PLACEHOLDER>
          3. <PLACEHOLDER>
          4. <PLACEHOLDER>
          5. <PLACEHOLDER>
          6. <PLACEHOLDER>
          7. <PLACEHOLDER>
          8. <PLACEHOLDER>
```

## Query result

The CNs ran without the engine and with `SIRIUS_CN_TRANSLATE_ONLY=1`. They accepted and dumped
every fragment and ran none, so the query ended with:

```
ERROR 1064: no buffered result for fragment instance 01a233c9-b718-7221-87e0-a4f64225fd6a
```

## JSON copies

The C++ tests under `test/cpp/starrocks/` read `<name>.json`, not `<name>.bin`, so the test
binary needs no thrift library. `thrift_to_json.py` in this directory made each `.json` from its
`.bin`, with the field and enum names of the StarRocks 4.1.3 IDL:

```bash
python3 thrift_to_json.py --idl <starrocks>/gensrc/thrift --thrift <thrift compiler> *.bin
```

The `.bin` files are byte-for-byte the ones recorded above (copied from
`experimental/starrocks/crates/starrocks-plan-translator/tests/fixtures/weather-4cn/` on the
branch `integration/starrocks-libsirius`). Run the script again after recording them again.

What the JSON shows about the scan: the 4 leaves hold 31 scan ranges (7, 8, 8 and 8). Three of
them name two files each, so there are 34 byte ranges, and together they cover each of the 4
files exactly once.

## Expected stage plan

`stage_plan.rs` on that branch prints this for the 7 instances; `test_translate_fragment.cpp`
expects the same text from the C++ translation:

```text
worker sets: frag2[4], frag1[2], frag0[1]
bindings:    frag2 -> [?, ?, ?, ?]   frag1 -> [127.0.0.1:8260, 127.0.0.1:8160]   frag0 -> [127.0.0.1:8160]

Stage S1 on frag2[4]
ExchangeSink x2 hash(RainToday) -> S2 [frag1#0..1]
└─ Aggregate partial keys=[RainToday] measures=[count(*)]
   └─ Scan FILES [RainToday]  shards=explicit_splits
Stage S2 on frag1[2]
ExchangeSink x4 gather -> S3 [frag0#0]
└─ Aggregate final keys=[RainToday] measures=[count(*)]
   └─ ExchangeSource x2 <- S1 senders=[frag2#0..3]
Stage S3 on frag0[1]
Output "result"
└─ ExchangeSource x4 <- S2 senders=[frag1#0..1]
```
