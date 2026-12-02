#!/usr/bin/env python3
"""Decodes a recorded `TExecPlanFragmentParams` (thrift binary protocol, as the StarRocks FE
sends it) into JSON with the IDL's field and enum names.

The C++ tests read the JSON, so the test binary needs neither libthrift nor code generated from
the StarRocks IDL. The field ids, names and types come from the IDL itself
(`thrift --gen json:merge`), so the script needs a thrift compiler and the StarRocks 4.1.3
`gensrc/thrift` directory, and no Python thrift package.

Usage:

    python3 thrift_to_json.py --idl <starrocks>/gensrc/thrift [--thrift <compiler>] \\
        leaf-0.bin [merge-0.bin ...]

Each `<name>.bin` is written next to itself as `<name>.json`.

Encoding: a struct is an object keyed by field name (keys sorted, unset fields left out); an
enum is its member name; a map is a list of `[key, value]` pairs; a `binary` is a hex string.
"""

import argparse
import json
import os
import shutil
import struct
import subprocess
import tempfile

ROOT_FILE = "InternalService.thrift"
ROOT_STRUCT = "TExecPlanFragmentParams"

BOOL, BYTE, DOUBLE, I16, I32, I64, STRING, STRUCT, MAP, SET, LIST = (
    2,
    3,
    4,
    6,
    8,
    10,
    11,
    12,
    13,
    14,
    15,
)
WIRE_TYPE = {
    "bool": BOOL,
    "i8": BYTE,
    "byte": BYTE,
    "double": DOUBLE,
    "i16": I16,
    "i32": I32,
    "enum": I32,
    "i64": I64,
    "string": STRING,
    "binary": STRING,
    "struct": STRUCT,
    "union": STRUCT,
    "exception": STRUCT,
    "map": MAP,
    "set": SET,
    "list": LIST,
}


def load_idl(idl_dir, thrift):
    out = tempfile.mkdtemp()
    try:
        subprocess.run(
            [
                thrift,
                "--gen",
                "json:merge",
                "-I",
                idl_dir,
                "-out",
                out,
                os.path.join(idl_dir, ROOT_FILE),
            ],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        with open(os.path.join(out, ROOT_FILE[: -len(".thrift")] + ".json")) as f:
            idl = json.load(f)
    finally:
        shutil.rmtree(out)
    structs = {s["name"]: {f["key"]: f for f in s["fields"]} for s in idl["structs"]}
    enums = {
        e["name"]: {m["value"]: m["name"] for m in e["members"]} for e in idl["enums"]
    }
    typedefs = {t["name"]: t for t in idl["typedefs"]}
    return structs, enums, typedefs


def type_of(holder, prefix=""):
    """The type of a field, or of a container's `elem`, `key` or `value`."""
    if prefix:
        ty = holder.get(prefix + "Type")
        return ty if ty is not None else {"typeId": holder[prefix + "TypeId"]}
    return holder.get("type") or {"typeId": holder["typeId"]}


class Decoder:
    def __init__(self, data, structs, enums, typedefs):
        self.data, self.pos = data, 0
        self.structs, self.enums, self.typedefs = structs, enums, typedefs

    def take(self, fmt):
        (value,) = struct.unpack_from(fmt, self.data, self.pos)
        self.pos += struct.calcsize(fmt)
        return value

    def resolve(self, ty):
        while ty["typeId"] == "typedef":
            ty = type_of(self.typedefs[ty["class"]])
        return ty

    def read_struct(self, class_name):
        fields, value = self.structs[class_name], {}
        while True:
            wire = self.take(">b")
            if wire == 0:
                return value
            key = self.take(">h")
            field = fields.get(key)
            if field is None:
                raise KeyError(
                    f"{class_name} has no field id {key}; is this the 4.1.3 IDL?"
                )
            ty = self.resolve(type_of(field))
            if WIRE_TYPE[ty["typeId"]] != wire:
                raise TypeError(
                    f"{class_name}.{field['name']}: wire type {wire} is not {ty['typeId']}"
                )
            value[field["name"]] = self.read(ty)

    def read(self, ty):
        ty = self.resolve(ty)
        type_id = ty["typeId"]
        if type_id == "bool":
            return self.take(">?")
        if type_id in ("i8", "byte"):
            return self.take(">b")
        if type_id == "i16":
            return self.take(">h")
        if type_id == "i32":
            return self.take(">i")
        if type_id == "enum":
            number = self.take(">i")
            return self.enums[ty["class"]].get(number, number)
        if type_id == "i64":
            return self.take(">q")
        if type_id == "double":
            return self.take(">d")
        if type_id in ("string", "binary"):
            size = self.take(">i")
            data = self.data[self.pos : self.pos + size]
            self.pos += size
            return data.hex() if type_id == "binary" else data.decode()
        if type_id in ("struct", "union", "exception"):
            return self.read_struct(ty["class"])
        if type_id in ("list", "set"):
            elem = self.resolve(type_of(ty, "elem"))
            wire, count = self.take(">b"), self.take(">i")
            assert count == 0 or wire == WIRE_TYPE[elem["typeId"]], (wire, elem)
            return [self.read(elem) for _ in range(count)]
        if type_id == "map":
            key_ty, value_ty = self.resolve(type_of(ty, "key")), self.resolve(
                type_of(ty, "value")
            )
            self.pos += 2
            return [
                [self.read(key_ty), self.read(value_ty)] for _ in range(self.take(">i"))
            ]
        raise TypeError(f"unsupported thrift type {type_id}")


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--idl", required=True, help="StarRocks gensrc/thrift directory"
    )
    parser.add_argument(
        "--thrift", default=shutil.which("thrift"), help="thrift compiler"
    )
    parser.add_argument("fixtures", nargs="+", help=".bin files to decode")
    args = parser.parse_args()
    idl = load_idl(args.idl, args.thrift)
    for source in args.fixtures:
        with open(source, "rb") as f:
            decoder = Decoder(f.read(), *idl)
        value = decoder.read_struct(ROOT_STRUCT)
        if decoder.pos != len(decoder.data):
            raise ValueError(
                f"{source}: {len(decoder.data) - decoder.pos} bytes left over"
            )
        with open(os.path.splitext(source)[0] + ".json", "w") as f:
            json.dump(value, f, indent=2, sort_keys=True)
            f.write("\n")


if __name__ == "__main__":
    main()
