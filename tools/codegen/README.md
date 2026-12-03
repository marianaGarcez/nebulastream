# tools/codegen — MEOS function generator

Generates NebulaStream's MEOS types and functions from the MEOS catalog. Ported from
[MobilityNebula](https://github.com/MobilityDB/MobilityNebula)'s `tools/codegen/codegen_nebula_sql.py`,
adapted to Leo Raasch's extensible data types: every MEOS type is a nominal STRUCT with one field holding
the value's bytes, e.g. `STRUCT "TGEOMPOINT" { meos: VARSIZED NOT NULL }`.

## Pipeline

```
MobilityDB @ nes-plugins/MEOS/MEOS_COMMIT
   ├── libmeos (all families)  ── docker/dependency/DevelopmentLocalMEOS.dockerfile
   └── MEOS-API run.py         ── meos-idl.json (the catalog, not committed)
                                     │
                                     ▼
              tools/codegen/codegen_nebula_sql.py  (reads it through jmeos/ SqlModel)
                                     │
                                     ▼
              nes-plugins/MEOS/Generated/{DataTypes,Functions,Aggregations}   (generated, never edited)
```

The hand-written runtime the generated code runs on lives in `nes-plugins/MEOS/Runtime/` and
`nes-plugins/MEOS/include/` (`MeosKernelRuntime.hpp`, `MeosLogicalFunction`, `MeosPhysicalFunction`,
`MeosLogicalRegistration.cpp`, `MeosRegistration.hpp`).

## Regenerating

1. Build the MEOS dev image (libmeos from MobilityDB at `MEOS_COMMIT`):
   `scripts/install-local-docker-environment.sh --meos`, or build
   `docker/dependency/DevelopmentLocalMEOS.dockerfile` directly.
2. Generate the catalog from the same MobilityDB commit with
   [MEOS-API](https://github.com/MobilityDB/MEOS-API) (inside the image, which has the headers):
   ```bash
   git clone https://github.com/MobilityDB/MEOS-API && cd MEOS-API
   pip install -r requirements.txt
   MDB_SRC_ROOT=<MobilityDB checkout at MEOS_COMMIT> python3 run.py /usr/local/include
   # -> output/meos-idl.json, with sourceCommit = MEOS_COMMIT
   ```
3. Run the generator inside the image (it needs clang-format 19, as `scripts/format.sh`):
   ```bash
   python3 tools/codegen/codegen_nebula_sql.py --catalog meos-idl.json --output-root . \
       --functions tgeompointFromText,asText,eIntersects,...   # omit for the whole catalog
   ```

`--functions` limits generation to a list of SQL names. Without it, the whole catalog is generated
(1,261 functions over 9,571 SQL signatures). `--aggregates` also emits the MEOS aggregates (25, over 271
overloads), run by `MeosAggregateRuntime.hpp` and reached through the parser's fallback to plugin aggregations.
The checked-in tree is generated with `--aggregates` over the whole catalog.

`meos-functions.txt` lists every generated function and signature (`name(args) -> result`), the aggregates, and the
hand-written aggregates (`stayLocationsAgg`, `clusterDBSCANAgg`, in `nes-plugins/MEOS/Runtime/MeosCustomAggregations.cpp`).

## Not ported yet

- Value (de)serializers for the types' text in sources and sinks: this branch has no
  `ValueSerializerRegistry` until it is rebased onto main (Leo's serializers). Until then, text goes in and
  out through generated functions (`tgeompointFromText`, `asText`).
- An `interval` or `date` is carried as its text (`'20 minutes'`, `'2000-01-01'`), read and written by MEOS's
  own codec (`SQL_AS_TEXT`), NebulaStream having neither type; a native type (Leo's `Date`) can replace it later.
- Functions answering rows (`timeSplit`, tiles) and array arguments (`...Pairs`) need table functions and
  arrays in NebulaStream.
- MEOS-typed constants as aggregate arguments.
- CI drift check (`--check`), committed catalog snapshot, and `surface.yaml`.
