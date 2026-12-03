#!/usr/bin/env python3
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The NebulaStream MEOS SQL surface, generated from the MEOS catalog as MobilityFlink's is.

Ported from MobilityNebula's tools/codegen/codegen_nebula_sql.py (https://github.com/MobilityDB/MobilityNebula).
MobilityFlink and MobilitySpark take their SQL surface from one generator, JMEOS `tools/codegen_jvm.py`,
vendored unchanged in `tools/codegen/jmeos/`. This generator reads the catalog through that generator's
model (`SqlModel`), so a MEOS SQL type has in NebulaStream the C type, the codec and the carried form it
has in Flink and Spark.

What differs from MobilityNebula: a MEOS value crosses NebulaStream as the nominal STRUCT of its type with a
single field holding its bytes, STRUCT "TGEOMPOINT" { meos: VARSIZED NOT NULL } (Leo Raasch's extensible data
types, the same pattern as his Timestamp { INT64 }), not as an opaque extension type over VARSIZED. The bytes
are the value's memory image where the catalog states one for its C type (typeEncodings[C].image), else the
form its codec writes. The kernels only ever see the bytes: MeosPhysicalFunction unwraps an argument's STRUCT
and wraps a MEOS answer into the STRUCT of its type (nes-plugins/MEOS/Runtime/MeosPhysicalFunction.cpp).

Each type is registered under its catalog SQL name in upper case, as NebulaStream registers every data type
(INT8, VARSIZED), and a schema names it regardless of case. The header each function is declared in is the
catalog's `file` field. The catalog must be generated (MEOS-API run.py) from the MobilityDB commit
nes-plugins/MEOS/MEOS_COMMIT pins, the commit docker/dependency/DevelopmentLocalMEOS.dockerfile builds libmeos
from; the generator rewrites MEOS_COMMIT from the catalog's sourceCommit.

Emitted (under nes-plugins/MEOS/Generated/, never edited by hand):
  DataTypes/MeosDataTypes.cpp   the text writer and reader of each MEOS type, in the table meosTypes()
  Functions/                    the table meosFunctions() of the logical functions by SQL name, one kernel per
                                SQL signature, each file of kernels describing its physical functions to the
                                plugin loader
  Aggregations/                 (with --aggregates) the MEOS aggregates; needs the MEOS aggregation runtime
  each directory's CMakeLists.txt  its sources, in the plugin's logical or physical library

The plugin registers the tables with the plugin loader (nes-plugins/MEOS/Runtime/MeosLogicalRegistration.cpp).

Usage (inside the MEOS development image, which has clang-format 19):
  codegen_nebula_sql.py --catalog meos-idl.json --output-root <NebulaStream root> [--functions a,b,c] [--aggregates]
"""
import argparse
import functools
import importlib.util
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent

# The clang-format major version scripts/format.sh pins (scripts/format.sh: CLANG_FORMAT version check)
CLANG_FORMAT_VERSION = 19

LICENSE = """/*
    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

        https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
*/
"""

CMAKE_LICENSE = """# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""


def load_jvm_generator():
    """JMEOS's generator, vendored unchanged; it loads its Spark sibling from its own directory."""
    path = HERE / 'jmeos' / 'codegen_jvm.py'
    spec = importlib.util.spec_from_file_location('codegen_jvm', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def load_catalog(path):
    """The MEOS catalog, as build_descriptor.load_catalog reads it."""
    with open(path) as fh:  # BINDING-HEADER-PARSE-OK: reads meos-idl.json, the catalog itself; no header is read
        return json.load(fh)


def sql_model(cj, cat):
    """JMEOS's SqlModel over the catalog. Where Flink binds the symbols of the JMEOS jar, NebulaStream
    calls libmeos itself, so the functions it may call are the public ones of the catalog."""
    callable_fns = {f['name']: {'ret': '', 'arg_types': []} for f in cat['functions'] if f.get('api') != 'internal'}
    return cj.SqlModel(cat, callable_fns)


def c_spelling(canonical):
    """A catalog `canonical` C type as C++ writes it in a declaration."""
    return canonical.replace(' *', '*').strip()


def literal(aux):
    """The C++ literal of the value the catalog states for a codec's trailing input, null where it
    states none (geo_as_hexewkb's endian, which MEOS reads as the machine's byte order)."""
    v = aux.get('default', 0)
    if v is None:
        return 'nullptr'
    return json.dumps(v) if isinstance(v, str) else str(v)


def ident(sql):
    return ''.join(p.capitalize() for p in re.split(r'[_ ]', sql))


def array_name(sql):
    """The name of the extension type of an array of `sql` (DOUBLE_PRECISION_ARRAY)"""
    return sql.upper().replace(' ', '_') + '_ARRAY'


class TypeLayer:
    """The extension type of each MEOS SQL type the model gives a codec."""

    def __init__(self, cj, cat):
        self.m = sql_model(cj, cat)
        self.by_name = {f['name']: f for f in cat['functions']}
        self.variant = cj.WKB_VARIANT
        self.headers = set()

    def fn(self, name):
        """The catalog record of a function the types call; its `file` is included for its declaration."""
        f = self.by_name[name]
        self.headers.add(f['file'])
        return f

    def encoder_call(self, enc, value, aux):
        """The call of the codec's encoder on `value`: its stated trailing inputs, the WKB variant a
        writer taking one beside the value reads, and the length it answers in `size`."""
        named = {a['name']: a for a in aux}
        args = [value]
        for p in self.fn(enc)['params'][1:]:
            if c_spelling(p['canonical']) == 'size_t*':
                args.append('&size')
            elif p['name'] in named:
                args.append(literal(named[p['name']]))
            elif p['name'] == 'variant':
                args.append(str(self.variant))
            else:
                raise SystemExit(f'{enc}: the catalog states no value for parameter {p["name"]}')
        return f'{enc}({", ".join(args)})'

    def decoder_call(self, kind, dec, aux):
        """The call of the codec's decoder on the WKB `wkb` or the terminated text `terminated`."""
        if kind == 'bytes':
            return f'{dec}(wkb.data(), wkb.size())'
        return f'{dec}(terminated.c_str(){"".join(", " + literal(a) for a in aux)})'

    def source(self, sql):
        """The C++ of the extension type of `sql`: its text writer, its text reader and its object."""
        kind, dec, enc, in_aux, out_aux = self.m.codec[sql]
        image = self.m.image.get(sql)
        ctype = c_spelling(self.fn(dec)['returnType']['canonical'])
        pointer = ctype.endswith('*')
        name = ident(sql)
        size_fn = image and image.get('size')
        carried = (f'memory image ({image["copy"]} / {size_fn or str(image["sizeBytes"]) + " bytes"})' if image
                   else f'{kind} form ({dec} / {enc})')
        text = 'the hex of its WKB' if kind == 'bytes' else f'its {kind} string'
        out = [f'/* {sql}: C type {self.m.sql_cbase[sql]}, carried as its {carried}, read and written as {text} */']

        # The text of the value the bytes carry; no bytes are no value, the answer of a function MEOS
        # answers none for, written as the empty text
        out += [f'std::string {name}ToText(std::span<const std::byte> bytes)', '{',
                '    if (bytes.empty())', '    {', '        return {};', '    }']
        if image:
            copy = self.fn(image['copy'])['name']
            base = ctype[:-1]
            out += ['    MEOS::Meos::ensureMeosInitialized();',
                    f'    auto* value = static_cast<{ctype}>(fromImage(bytes, [](const void* laid) -> void* '
                    f'{{ return {copy}(static_cast<const {base}*>(laid)); }}));',
                    '    size_t size = 0;',
                    f'    auto* written = {self.encoder_call(enc, "value", out_aux)};',
                    '    std::free(value);',
                    f'    if (written == nullptr) {{ cannotWrite("{sql}"); }}',
                    ('    auto text = hex(std::as_bytes(std::span{written, size}));' if kind == 'bytes'
                     else '    std::string text{written};'),
                    '    std::free(written);',
                    '    return text;']
        elif kind == 'bytes':
            # the bytes are the codec's form, the WKB itself
            out.append('    return hex(bytes);')
        else:
            # the bytes are the codec's string
            out.append('    return textOf(bytes);')
        out += ['}', '']

        # The bytes of the value the text states
        out += [f'std::vector<std::byte> {name}FromText(std::string_view text)', '{',
                '    MEOS::Meos::ensureMeosInitialized();']
        out.append('    const auto wkb = unhex(text);' if kind == 'bytes' else '    const std::string terminated{text};')
        out.append(f'    auto value = {self.decoder_call(kind, dec, in_aux)};')
        if pointer:
            out.append(f'    if (value == nullptr) {{ cannotRead("{sql}", text); }}')
        if image:
            size = f'static_cast<size_t>({self.fn(size_fn)["name"]}(value))' if size_fn else f'size_t{{{image["sizeBytes"]}}}'
            out += [f'    auto carried = image(value, {size});', '    std::free(value);', '    return carried;']
        else:
            # read to check it, then carried in the codec's form
            out.append('    std::free(value);' if pointer else '    static_cast<void>(value);')
            out.append('    return bytesOf(std::span{wkb});' if kind == 'bytes'
                       else '    return bytesOf(std::span{terminated});')
        out += ['}', '']
        return '\n'.join(out)

    def bytea_source(self):
        """The C++ of the extension type of `bytea`, the WKB a reader takes and a writer answers, as JMEOS's
        #_arg and #_ret carry a bytea as a byte[]: its bytes carried as they are, read and written as their
        upper-case hex, as #source writes the bytes of a byte codec"""
        return '\n'.join([
            '/* bytea: the bytes of a WKB, carried as they are, read and written as their hex */',
            'std::string ByteaToText(std::span<const std::byte> bytes)', '{',
            '    if (bytes.empty())', '    {', '        return {};', '    }',
            '    return hex(bytes);', '}', '',
            'std::vector<std::byte> ByteaFromText(std::string_view text)', '{',
            '    const auto wkb = unhex(text);', '    return bytesOf(std::span{wkb});', '}', ''])

    def array_source(self, sql):
        """The C++ of the extension type of an array of `sql`, as MobilityFlink's ARRAY of the value class
        carries it: the number of elements, then each element's bytes after their length, read and written in
        PostgreSQL's array text form, each element by the reader and writer of `sql` (#arrayToText,
        #arrayFromText)."""
        name = ident(sql)
        return '\n'.join([
            f'/* {sql}[]: an array of {sql}, carried as its number of elements, then each element after its length, '
            f'read and written as PostgreSQL writes an array of {sql} */',
            f'std::string {name}ArrayToText(std::span<const std::byte> bytes)', '{',
            f'    return arrayToText(bytes, {name}ToText);', '}', '',
            f'std::vector<std::byte> {name}ArrayFromText(std::string_view text)', '{',
            f'    return arrayFromText(text, "{sql}[]", {name}FromText);', '}', ''])

    def scalar_array_source(self, sql, el):
        """The C++ of the extension type of an array of the SQL scalar `sql`, as #array_source writes that of an
        array of a MEOS type: each element carried as the C value it is laid in (text as its string), read and
        written in PostgreSQL's array text form by the codec the catalog's sqlTypes[sql].element states
        (int32_in and int32_out for integer), as JMEOS's #_array_arg reads each element of a Flink ARRAY. The
        type has no element type, since no extension type stands for a SQL scalar."""
        name = ident(sql) + 'Element'
        ct = el['cType']
        codec = el['codec']
        out = [f'/* {sql}[]: an array of {sql}, each element carried as its C value ({ct}), read and written by '
               f'{codec["decoder"]} and {codec["encoder"]} */']
        if el['byValue']:
            out += [f'std::string {name}ToText(std::span<const std::byte> bytes)', '{',
                    f'    {ct} value{{}};',
                    '    std::memcpy(&value, bytes.data(), std::min(bytes.size(), sizeof(value)));',
                    '    [[maybe_unused]] size_t size = 0;',
                    f'    char* written = {self.encoder_call(codec["encoder"], "value", codec["encoderAux"])};',
                    f'    if (written == nullptr) {{ cannotWrite("{sql}"); }}',
                    '    std::string text{written};', '    std::free(written);', '    return text;', '}', '',
                    f'std::vector<std::byte> {name}FromText(std::string_view text)', '{',
                    '    MEOS::Meos::ensureMeosInitialized();', '    const std::string terminated{text};',
                    f'    {ct} value = {self.decoder_call("text", self.fn(codec["decoder"])["name"], codec["decoderAux"])};',
                    '    return image(&value, sizeof(value));', '}', '']
        else:
            # a text is carried as its string, which the reader of its element makes a text of when a function
            # takes it (MeosRuntime::Array#texts)
            self.fn(codec['decoder'])
            self.fn(codec['encoder'])
            out += [f'std::string {name}ToText(std::span<const std::byte> bytes)', '{',
                    '    return textOf(bytes);', '}', '',
                    f'std::vector<std::byte> {name}FromText(std::string_view text)', '{',
                    '    return bytesOf(std::span{text});', '}', '']
        arr = ident(sql)
        out += [f'std::string {arr}ArrayToText(std::span<const std::byte> bytes)', '{',
                f'    return arrayToText(bytes, {name}ToText);', '}', '',
                f'std::vector<std::byte> {arr}ArrayFromText(std::string_view text)', '{',
                f'    return arrayFromText(text, "{sql}[]", {name}FromText);', '}', '']
        return '\n'.join(out)

    def table(self, sqls, arrays=(), scalar_arrays=()):
        """The table of the types, each the name of the nominal STRUCT carrying it ({meos: VARSIZED}, Leo's
        extensible-data-types model) with the functions writing and reading its text, which the plugin registers
        (nes-plugins/MEOS/MeosLogicalRegistration.cpp); the arrays #array_source and #scalar_array_source write
        among them"""
        rows = [f'    MeosType{{"{sql.upper()}", {ident(sql)}ToText, {ident(sql)}FromText}}' for sql in sqls]
        rows += [f'    MeosType{{"{sql.upper()}_ARRAY", {ident(sql)}ArrayToText, {ident(sql)}ArrayFromText}}' for sql in arrays]
        rows += [f'    MeosType{{"{array_name(sql)}", {ident(sql)}ArrayToText, {ident(sql)}ArrayFromText}}'
                 for sql in scalar_arrays]
        count = len(rows)
        rows = ',\n'.join(rows)
        return ['}', '', 'namespace NES', '{', '',
                f'std::span<const MeosType> meosTypes()', '{',
                f'    static constexpr std::array<MeosType, {count}> types{{{{', rows, '    }};',
                '    return types;', '}', '', '}']


PREAMBLE = r'''
/* AUTO-GENERATED by tools/codegen/codegen_nebula_sql.py from the MEOS catalog -- do not edit by hand.
 * One nominal STRUCT type {meos: VARSIZED} per MEOS SQL type, carrying the form MobilityFlink's value class carries. */

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <span>
#include <string>
#include <string_view>
#include <vector>
#include <strings.h>

extern "C" {
@HEADERS@
}

#include <array>
#include <MEOSWrapper.hpp>
#include <ErrorHandling.hpp>
#include <MeosRegistration.hpp>

namespace
{
[[noreturn]] void cannotWrite(std::string_view type)
{
    throw NES::FormattingError("MEOS cannot write a value of {}", type);
}

[[noreturn]] void cannotRead(std::string_view type, std::string_view text)
{
    throw NES::CannotFormatSourceData("MEOS reads no value of {} from '{}'", type, text);
}

/// The upper-case hex of the bytes, the text MobilityFlink renders a WKB in.
std::string hex(std::span<const std::byte> bytes)
{
    static constexpr std::string_view digits = "0123456789ABCDEF";
    std::string text;
    text.reserve(2 * bytes.size());
    for (const auto byte : bytes)
    {
        text.push_back(digits[std::to_integer<uint8_t>(byte) >> 4U]);
        text.push_back(digits[std::to_integer<uint8_t>(byte) & 0xFU]);
    }
    return text;
}

/// The bytes the hex states, as the MEOS WKB readers take them.
std::vector<uint8_t> unhex(std::string_view text)
{
    const auto digit = [text](const char c) -> uint8_t
    {
        if (c >= '0' and c <= '9')
        {
            return c - '0';
        }
        if (c >= 'A' and c <= 'F')
        {
            return c - 'A' + 10;
        }
        if (c >= 'a' and c <= 'f')
        {
            return c - 'a' + 10;
        }
        throw NES::CannotFormatSourceData("'{}' is not hexadecimal", text);
    };
    if (text.size() % 2 != 0)
    {
        throw NES::CannotFormatSourceData("'{}' has an odd number of hexadecimal digits", text);
    }
    std::vector<uint8_t> bytes(text.size() / 2);
    for (size_t i = 0; i < bytes.size(); ++i)
    {
        bytes[i] = static_cast<uint8_t>((digit(text[2 * i]) << 4U) | digit(text[2 * i + 1]));
    }
    return bytes;
}

/// A copy of the bytes the span holds.
template <typename T>
std::vector<std::byte> bytesOf(std::span<const T> held)
{
    const auto bytes = std::as_bytes(held);
    return {bytes.begin(), bytes.end()};
}

/// The string the bytes hold.
std::string textOf(std::span<const std::byte> bytes)
{
    std::string text(bytes.size(), '\0');
    std::memcpy(text.data(), bytes.data(), bytes.size());
    return text;
}

/// The value whose memory image the bytes hold, as the catalog's copy function copies it from the image
/// laid in memory malloc allocates, as MEOS allocates, which aligns it for any type.
void* fromImage(std::span<const std::byte> bytes, void* (*copy)(const void*))
{
    void* laid = std::malloc(bytes.size());
    std::memcpy(laid, bytes.data(), bytes.size());
    void* value = copy(laid);
    std::free(laid);
    return value;
}

/// The memory image of the value, the size bytes it is laid in.
std::vector<std::byte> image(const void* value, const size_t size)
{
    std::vector<std::byte> bytes(size);
    std::memcpy(bytes.data(), value, size);
    return bytes;
}

/// The text of the array the bytes carry (its number of elements, then each element after its length) in the form
/// PostgreSQL's array_out writes a one-dimensional array: the texts element writes, in braces, separated by commas,
/// a text quoted where it is empty, is NULL or holds a brace, a comma, a double quote, a backslash or white space,
/// each double quote and backslash in it escaped by a backslash. No bytes are no value, written as the empty text.
std::string arrayToText(std::span<const std::byte> bytes, std::string (*element)(std::span<const std::byte>))
{
    if (bytes.empty())
    {
        return {};
    }
    uint32_t count = 0;
    std::memcpy(&count, bytes.data(), sizeof(count));
    size_t at = sizeof(count);
    std::string text{"{"};
    for (uint32_t i = 0; i < count; ++i)
    {
        uint32_t size = 0;
        std::memcpy(&size, bytes.data() + at, sizeof(size));
        at += sizeof(size);
        const auto written = element(bytes.subspan(at, size));
        at += size;
        if (i > 0)
        {
            text += ',';
        }
        const bool quoted = written.empty() or strcasecmp(written.c_str(), "NULL") == 0
            or written.find_first_of("{},\"\\ \t\n\r\v\f") != std::string::npos;
        if (not quoted)
        {
            text += written;
            continue;
        }
        text += '"';
        for (const char c : written)
        {
            if (c == '"' or c == '\\')
            {
                text += '\\';
            }
            text += c;
        }
        text += '"';
    }
    text += '}';
    return text;
}

/// The bytes of the array of `type` the text states in the form PostgreSQL's array_in reads a one-dimensional
/// array (braces around elements separated by commas, an element quoted in double quotes or not, a backslash
/// escaping the character after it, the white space around an unquoted element dropped), each element read by
/// element; an array of MEOS values holds no NULL.
std::vector<std::byte> arrayFromText(std::string_view text, std::string_view type, std::vector<std::byte> (*element)(std::string_view))
{
    const auto space = [](const char c) { return c == ' ' or c == '\t' or c == '\n' or c == '\r' or c == '\v' or c == '\f'; };
    size_t at = 0;
    const auto skip = [&]
    {
        while (at < text.size() and space(text[at]))
        {
            ++at;
        }
    };
    skip();
    if (at == text.size() or text[at] != '{')
    {
        cannotRead(type, text);
    }
    ++at;
    std::vector<std::byte> carried(sizeof(uint32_t));
    uint32_t count = 0;
    skip();
    bool closed = at < text.size() and text[at] == '}';
    if (closed)
    {
        ++at;
    }
    while (not closed)
    {
        skip();
        std::string value;
        if (at < text.size() and text[at] == '"')
        {
            ++at;
            while (at < text.size() and text[at] != '"')
            {
                if (text[at] == '\\')
                {
                    ++at;
                }
                if (at < text.size())
                {
                    value += text[at++];
                }
            }
            if (at == text.size())
            {
                cannotRead(type, text);
            }
            ++at;
            skip();
        }
        else
        {
            size_t kept = 0;
            while (at < text.size() and text[at] != ',' and text[at] != '}')
            {
                if (text[at] == '{' or text[at] == '"')
                {
                    cannotRead(type, text);
                }
                if (text[at] == '\\' and at + 1 < text.size())
                {
                    ++at;
                    value += text[at++];
                    kept = value.size();
                    continue;
                }
                value += text[at++];
                if (not space(value.back()))
                {
                    kept = value.size();
                }
            }
            value.resize(kept);
            if (value.empty() or strcasecmp(value.c_str(), "NULL") == 0)
            {
                cannotRead(type, text);
            }
        }
        if (at == text.size() or (text[at] != ',' and text[at] != '}'))
        {
            cannotRead(type, text);
        }
        closed = text[at++] == '}';
        const auto bytes = element(value);
        const auto size = static_cast<uint32_t>(bytes.size());
        const auto from = carried.size();
        carried.resize(from + sizeof(size) + size);
        std::memcpy(carried.data() + from, &size, sizeof(size));
        std::memcpy(carried.data() + from + sizeof(size), bytes.data(), size);
        ++count;
    }
    skip();
    if (at != text.size())
    {
        cannotRead(type, text);
    }
    std::memcpy(carried.data(), &count, sizeof(count));
    return carried;
}

'''


# ───────────────────────── the functions ─────────────────────────
#
# Every SQL signature the catalog states for a public MEOS function becomes one overload of the
# NebulaStream function of its SQL name (MeosLogicalFunction), computed by one kernel: a C++ function
# reading the arguments a MeosPhysicalFunction hands it, calling MEOS and answering in the form it reads
# back (MeosKernelRuntime.hpp). The name is the signature's altSqlName where the catalog states one,
# else its sqlName, else the function's sqlfn, as SqlModel.signatures reads it for Flink and Spark.
# Every composition the catalog states (its top-level `compositions`: a SQL function MobilityDB writes as
# casts of its arguments and a call of another function, `expandSpace(tgeompoint, float)` being
# `expandSpace($1::stbox, $2)`) becomes one overload as well, its kernel calling the casts and then the
# call, as codegen_jvm._composition_overload builds its eval for Flink and Spark.

# The NebulaStream data type of each SQL scalar type, and the C type of the slot it is written in
SQL_SCALAR = {
    'boolean': ('BOOLEAN', 'bool'), 'smallint': ('INT16', 'int16_t'), 'integer': ('INT32', 'int32_t'),
    'bigint': ('INT64', 'int64_t'), 'float': ('FLOAT64', 'double'), 'double precision': ('FLOAT64', 'double'),
}
# The SQL types carried as their text, read and written by the text codec the catalog states for their C type
# (typeEncodings): an interval ('20 minutes') and a date ('2000-01-01'), NebulaStream having neither
SQL_AS_TEXT = {'interval': 'Interval', 'date': 'DateADT'}
# The C types a number is passed as, and those a number answers in
C_NUMBER = {'bool', 'int', 'int16_t', 'int32_t', 'uint32_t', 'int64_t', 'uint64_t', 'double', 'uint8_t'}
# The guards of a PG wrapper returning NULL for a null pointer it receives (shape.nullableResult)
POINTER_NULL = {'if (! result)', 'if (result == NULL)'}
# The answer of no value, which the MeosPhysicalFunction reads as NULL
ABSENT = 'MeosRuntime::absent()'
KERNELS_PER_FILE = 250
# The largest arity MeosPhysicalFunction calls a kernel with (MEOS_KERNEL_MAX_ARITY)
MAX_ARITY = 13


def no_value(none):
    return f'    {{\n        return {none};\n    }}'


class FunctionLayer:
    """The overloads and kernels of every SQL signature the types of the TypeLayer carry."""

    def __init__(self, types, cat, taken, cj, only=None):
        self.cj = cj
        # the SQL names to generate (lower case), None for every one the catalog states (--functions)
        self.only = only
        self.t = types
        self.m = types.m
        self.cat = cat
        # the names NebulaStream's own functions take, which a MEOS function cannot take as well
        self.taken = {n.upper() for n in taken}
        self.enums = {e['name'] for e in cat.get('enums', [])}
        self.members = {v['name'] for e in cat.get('enums', []) for v in (e.get('values') or []) if isinstance(v, dict)}
        self.overloads = {}   # SQL name -> [(NebulaStream argument types, result type, key)]
        self.kernels = []     # (key, C++ source, physical argument types, physical result type)
        self.left = {}        # reason -> count
        self.arrays = set()   # the SQL types an array of which some signature carries
        # the element of an array of each SQL scalar, its C type and its codec (sqlTypes[<scalar>].element)
        self.elements = {s: e['element'] for s, e in (cat.get('sqlTypes') or {}).items() if e.get('element')}
        self.scalar_arrays = set()   # the SQL scalars an array of which some signature carries

    def leave(self, why):
        self.left[why] = self.left.get(why, 0) + 1

    def nes_type(self, sql):
        """The NebulaStream data type a SQL type is carried in, and the physical type of its value; an array of
        values carried as their memory image is a type of its own (TypeLayer.array_source)"""
        if sql.endswith('[]') and sql[:-2] in self.m.image:
            self.arrays.add(sql[:-2])
            return f'{sql[:-2].upper()}_ARRAY', 'VARSIZED'
        if sql.endswith('[]') and sql[:-2] in self.elements:
            self.scalar_arrays.add(sql[:-2])
            return array_name(sql[:-2]), 'VARSIZED'
        # an array of a type carried by value (a cell), each element carried as a value of the type is, by its
        # codec, as JMEOS's #_array_arg carries an array of cells (TypeLayer.array_source)
        if sql.endswith('[]') and sql[:-2] in self.m.codec and sql[:-2] in self.m.sql_byvalue:
            self.arrays.add(sql[:-2])
            return f'{sql[:-2].upper()}_ARRAY', 'VARSIZED'
        if sql in self.m.codec:
            return sql.upper(), 'VARSIZED'
        if sql == 'text' or sql in SQL_AS_TEXT:
            return 'VARSIZED', 'VARSIZED'
        if sql == 'bytea':
            return 'BYTEA', 'VARSIZED'
        if sql in SQL_SCALAR:
            return SQL_SCALAR[sql][0], SQL_SCALAR[sql][0]
        if sql == 'timestamptz':
            # NebulaStream's timestamp, milliseconds from the Unix epoch (MeosRuntime::timestamptz)
            return 'UINT64', 'UINT64'
        return None

    def bound_literal(self, value, ctype):
        """The C literal passing the value a wrapper binds to a parameter of C type `ctype`, as
        codegen_jvm._bound_literal reads it: a macro or enum member stands for its catalog value"""
        if value in self.members and ctype in self.enums:
            return value
        v = self.m.consts.get(value, value)
        if isinstance(v, bool):
            v = 'true' if v else 'false'
        if v in ('true', 'false'):
            return v if ctype == 'bool' else None
        if v == 'NULL':
            return 'nullptr' if ctype.endswith('*') else None
        try:
            x = float(v)
        except (TypeError, ValueError):
            return None
        if ctype == 'double':
            return repr(x)
        if x != int(x) or ctype not in C_NUMBER:
            return None
        return f'static_cast<{ctype}>({int(x)})'

    def argument(self, k, sql, p, pre, post):
        """The C expression passing argument k, of SQL type `sql`, to parameter p, with the statements
        reading it (`pre`) and freeing what they allocate (`post`); None where no rule passes it"""
        ctype = c_spelling(p['canonical'])
        base = ctype.replace('const ', '').replace('struct ', '').rstrip('*').strip()
        a = f'a{k}'
        if sql in self.m.codec:
            kind, dec, enc, in_aux, out_aux = self.m.codec[sql]
            pre.append(f'    const MeosRuntime::Value v{k}{{{a}}};')
            pre.append(f'    if (v{k}.empty())\n' + no_value('@NONE@'))
            if sql in self.m.image and ctype.endswith('*'):
                return f'static_cast<{base}*>(v{k}.get())'
            if kind == 'bytes' and not ctype.endswith('*'):
                self.t.fn(dec)
                return f'{dec}(v{k}.bytes(), v{k}.size())'
            if kind != 'bytes' and ctype.endswith('*'):
                # carried as the codec's string, decoded for the call
                self.t.fn(dec)
                pre.append(f'    auto* d{k} = {dec}(MeosRuntime::text({a}).c_str());')
                pre.append(f'    if (d{k} == nullptr)\n' + no_value('@NONE@'))
                post.append(f'    std::free(d{k});')
                return f'd{k}'
            return None
        if sql == 'text':
            pre.append(f'    const std::string s{k} = MeosRuntime::text({a});')
            if ctype == 'const char*':
                return f's{k}.c_str()'
            if ctype in ('text*', 'const text*'):
                self.t.fn('cstring_to_text')
                pre.append(f'    text* t{k} = cstring_to_text(s{k}.c_str());')
                post.append(f'    std::free(t{k});')
                return f't{k}'
            if ctype in self.m.enum_parser:
                parser = self.t.fn(self.m.enum_parser[ctype])['name']
                return f'{parser}(s{k}.c_str())'
            return None
        if sql in SQL_AS_TEXT:
            return self.text_argument(k, sql, ctype, base, f'MeosRuntime::text({a}).c_str()', pre, post)
        if sql == 'bytea' and base == 'uint8_t' and ctype.endswith('*'):
            # the WKB a reader takes, whose length SqlModel.visible folds into it (#_byte_arrays): the bytes
            # and their length fill the buffer and the length parameter
            pre.append(f'    const MeosRuntime::Value v{k}{{{a}}};')
            pre.append(f'    if (v{k}.empty())\n' + no_value('@NONE@'))
            return f'v{k}.bytes(), v{k}.size()'
        if sql in SQL_SCALAR and ctype in C_NUMBER:
            return f'static_cast<{ctype}>(MeosRuntime::number<{SQL_SCALAR[sql][1]}>({a}))'
        if sql == 'timestamptz' and ctype == 'TimestampTz':
            return f'MeosRuntime::timestamptz(MeosRuntime::number<uint64_t>({a}))'
        return None

    def text_codec(self, sql):
        """The reader and the writer of the text a type of SQL_AS_TEXT is carried as, and the literals the reader
        takes after the text"""
        enc = (self.cat.get('typeEncodings') or {}).get(SQL_AS_TEXT[sql]) or {}
        if 'text' not in (enc.get('decoders') or {}) or 'text' not in (enc.get('encoders') or {}):
            return None
        aux = ''.join(f', {literal(x)}' for x in (enc.get('decoderAux') or {}).get('text') or [])
        return enc['decoders']['text'], enc['encoders']['text'], aux

    def text_argument(self, k, sql, ctype, base, source, pre, post):
        """The C expression passing the value the text `source` states to a parameter of C type `ctype`: a pointer
        (Interval *), freed after the call, or a value (DateADT). A text the reader refuses raises its error."""
        got = self.text_codec(sql)
        if got is None or base != SQL_AS_TEXT[sql]:
            return None
        dec, _, aux = got
        self.t.fn(dec)
        pre.append('    meos_errno_reset();')
        pre.append(f'    auto t{k} = {dec}({source}{aux});')
        pre.append(f'    MeosRuntime::raised("{dec}");')
        if ctype.endswith('*'):
            pre.append(f'    if (t{k} == nullptr)\n' + no_value('@NONE@'))
            post.append(f'    std::free(t{k});')
        return f't{k}'

    def array_argument(self, k, sql, p, pre):
        """The C array of the values an array argument k carries, as #_array_arg passes MEOS the array of
        the values a Flink ARRAY decodes to; MEOS reads its length off the parameter beside it"""
        ctype = c_spelling(p['canonical'])
        elem = sql[:-2]
        image = self.m.image.get(elem)
        if image is None and elem in self.elements:
            return self.scalar_array_argument(k, self.elements[elem], p, pre)
        if image is None and elem in self.m.codec and elem in self.m.sql_byvalue:
            return self.byvalue_array_argument(k, elem, p, pre)
        if image is None:
            return None
        if ctype.endswith('**'):
            pre.append(f'    MeosRuntime::Array v{k}{{a{k}}};')
            pre.append(f'    if (v{k}.empty())\n' + no_value('@NONE@'))
            # through void*, since C++ refuses to cast void** to a const-qualified T**
            return f'static_cast<{ctype}>(static_cast<void*>(v{k}.get()))'
        # A contiguous array of structs (raster_value_series reads Span *spans), as JMEOS's #_array_arg
        # passes one: each element is the memory image of a value whose C type is that struct, so its
        # bytes are laid end to end at the size #struct_layout gives the catalog struct. An image of a size
        # the catalog states (sizeBytes) is the struct's; one its size function measures (cbuffer_mem_size) is
        # the value laid from its start, the struct its first bytes, as JMEOS copies them off the decoded value.
        base = self.cj._base(p['canonical'])
        lay = self.m.layout(base) if self.cj._single_pointer(p['canonical']) else None
        if lay is None or self.m.sql_cbase.get(elem) != base or image.get('sizeBytes', lay[0]) != lay[0]:
            return None
        pre.append(f'    MeosRuntime::Array v{k}{{a{k}}};')
        pre.append(f'    if (v{k}.empty())\n' + no_value('@NONE@'))
        return f'static_cast<{ctype}>(v{k}.structs({lay[0]}))'

    def byvalue_array_argument(self, k, sql, p, pre):
        """The contiguous C array of the values of an array argument k of a type carried by value (a cell), or
        None: each element read by the decoder of its bytes codec, as #argument reads one value of the type, and
        the values laid end to end (MeosRuntime::Array#values), as JMEOS's #_array_arg passes MEOS an array of
        cells (h3indexset_make reads uint64_t *values)"""
        kind, dec, enc, in_aux, out_aux = self.m.codec[sql]
        ctype = c_spelling(p['canonical'])
        vt = c_spelling(self.t.fn(dec)['returnType']['canonical'])
        if kind != 'bytes' or not self.cj._single_pointer(p['canonical']) or \
                self.cj._base(p['canonical']) != self.cj._base(vt):
            return None
        pre.append(f'    MeosRuntime::Array v{k}{{a{k}}};')
        pre.append(f'    if (v{k}.empty())\n' + no_value('@NONE@'))
        return (f'static_cast<{ctype}>(v{k}.values<{vt}>([](const uint8_t* wkb, size_t size) '
                f'{{ return {dec}(wkb, size); }}))')

    def byvalue_array_answer(self, sql, f, length):
        """The statements answering an array result `r` of a type carried by value (a cell), or None: the
        contiguous C values MEOS answers (uint64_t *), each carried as the bytes the encoder of its codec writes,
        as #answer carries one value of the type (MeosRuntime::encoded), as JMEOS's #_setret_column encodes each
        cell of an array"""
        kind, dec, enc, in_aux, out_aux = self.m.codec[sql]
        rc = f['returnType']['canonical']
        vt = c_spelling(self.t.fn(dec)['returnType']['canonical'])
        if kind != 'bytes' or not self.cj._single_pointer(rc) or self.cj._base(rc) != self.cj._base(vt):
            return None
        call = self.t.encoder_call(enc, 'value', out_aux)
        return [f'    return MeosRuntime::encoded<{vt}>(r, static_cast<int>({length}), '
                f'[](const {vt} value, size_t* written) {{ size_t size = 0; uint8_t* w = {call}; *written = size; '
                f'return w; }});']

    def scalar_array_argument(self, k, el, p, pre):
        """The C array of the values of an array argument k of a SQL scalar whose element is `el`, or None: the
        contiguous C values MEOS reads (int *, TimestampTz *), as JMEOS's #_array_arg passes an array of scalars,
        or the texts the reader of the element makes (text **), released after the call, as it passes a text
        array"""
        ctype = c_spelling(p['canonical'])
        if self.cj._base(p['canonical']) != self.cj._base(el['cType']):
            return None
        if el['byValue'] and self.cj._single_pointer(p['canonical']):
            call = f'static_cast<{ctype}>(v{k}.structs(sizeof({el["cType"]})))'
        elif not el['byValue'] and ctype.endswith('**'):
            dec = self.t.fn(el['codec']['decoder'])['name']
            call = (f'static_cast<{ctype}>(static_cast<void*>(v{k}.texts([](const char* s) '
                    f'{{ return static_cast<void*>({dec}(s)); }})))')
        else:
            return None
        pre.append(f'    MeosRuntime::Array v{k}{{a{k}}};')
        pre.append(f'    if (v{k}.empty())\n' + no_value('@NONE@'))
        return call

    def scalar_array_answer(self, el, f, length):
        """The statements answering an array result `r` of a SQL scalar whose element is `el`, or None: the
        contiguous C values MEOS answers (TimestampTz *), each carried as its C value, or its texts (text **),
        each carried as the string the writer of the element gives it, as JMEOS's #_setret_column reads them"""
        rc = f['returnType']['canonical']
        # cluster ids (geo_cluster_dbscan answers uint32_t *) are the integers of the same bytes: a noise point,
        # UINT32_MAX, is -1
        if el['byValue'] and self.cj._single_pointer(rc) and self.cj._base(rc) == 'uint32_t' \
                and self.cj._base(el['cType']) in ('int', 'int32', 'int32_t'):
            return [f'    return MeosRuntime::structs(r, static_cast<int>({length}), sizeof({el["cType"]}));']
        if self.cj._base(rc) != self.cj._base(el['cType']):
            return None
        if el['byValue'] and self.cj._single_pointer(rc):
            return [f'    return MeosRuntime::structs(r, static_cast<int>({length}), sizeof({el["cType"]}));']
        if not el['byValue'] and c_spelling(rc).endswith('**'):
            base = self.cj._base(rc)
            call = self.t.encoder_call(el['codec']['encoder'], f'static_cast<const {base}*>(v)', el['codec']['encoderAux'])
            return [f'    return MeosRuntime::texts(static_cast<void**>(static_cast<void*>(r)), static_cast<int>({length}), '
                    f'[](void* v) -> char* {{ size_t size = 0; return {call}; }});']
        return None

    def answer(self, sql, f, length=None):
        """The statements answering the result `r` of SQL type `sql`, and the answer of no value; None
        where no rule answers it. An array answer (shape.arrayReturn) holds `length` values."""
        rc = c_spelling(f['returnType']['canonical'])
        none = 'MeosRuntime::none()'
        if sql.endswith('[]'):
            image = self.m.image.get(sql[:-2])
            if not image and sql[:-2] in self.elements and length is not None:
                got = self.scalar_array_answer(self.elements[sql[:-2]], f, length)
                return (got, none) if got else None
            if not image and sql[:-2] in self.m.codec and sql[:-2] in self.m.sql_byvalue and length is not None:
                got = self.byvalue_array_answer(sql[:-2], f, length)
                return (got, none) if got else None
            if not image or length is None:
                return None
            if not rc.endswith('**'):
                # A contiguous array of structs (spanset_spans answers Span *), as JMEOS's
                # #_setret_column reads one: element i is the struct at i times the size #struct_layout
                # gives it, carried as the memory image of a value whose C type is that struct.
                base = self.cj._base(f['returnType']['canonical'])
                lay = self.m.layout(base) if self.cj._single_pointer(f['returnType']['canonical']) else None
                if lay is None or self.m.sql_cbase.get(sql[:-2]) != base or image.get('sizeBytes', lay[0]) != lay[0]:
                    return None
                return [f'    return MeosRuntime::structs(r, static_cast<int>({length}), {lay[0]});'], none
            if image.get('size'):
                sf = self.t.fn(image['size'])
                pt = c_spelling(sf['params'][0]['canonical'])
                size = f'[](const void* e) {{ return static_cast<size_t>({sf["name"]}(static_cast<{pt}>(e))); }}'
            else:
                size = f'[](const void*) {{ return size_t{{{image["sizeBytes"]}}}; }}'
            return [f'    return MeosRuntime::array(reinterpret_cast<void**>(r), static_cast<int>({length}), {size});'], none
        if sql in self.m.codec:
            kind, dec, enc, in_aux, out_aux = self.m.codec[sql]
            image = self.m.image.get(sql)
            if image and rc.endswith('*'):
                if image.get('size'):
                    # the size function takes the C type of the value, of which the result may be a subtype
                    # (a TSequence is a Temporal), as C converts it
                    sf = self.t.fn(image['size'])
                    pt = c_spelling(sf['params'][0]['canonical'])
                    size = f'static_cast<size_t>({sf["name"]}(static_cast<{pt}>(static_cast<const void*>(r))))'
                else:
                    size = f'size_t{{{image["sizeBytes"]}}}'
                return ['    if (r == nullptr)\n' + no_value(ABSENT), f'    return MeosRuntime::image(r, {size});'], none
            if kind == 'bytes' and not rc.endswith('*'):
                call = self.t.encoder_call(enc, 'r', out_aux)
                return ['    size_t size = 0;', f'    auto* w = {call};',
                        '    auto* answer = MeosRuntime::bytes(w, size);', '    std::free(w);',
                        '    return answer;'], none
            if kind != 'bytes' and rc.endswith('*'):
                call = self.t.encoder_call(enc, 'r', out_aux)
                return ['    if (r == nullptr)\n' + no_value(ABSENT), '    size_t size = 0;', f'    char* w = {call};',
                        '    std::free(r);', '    return MeosRuntime::string(w);'], none
            return None
        if sql == 'bytea' and rc == 'uint8_t*' and length is not None:
            # the WKB a writer answers, its length in its size out-parameter, as JMEOS's #_ret reads it
            return ['    if (r == nullptr)\n' + no_value(ABSENT), f'    auto* answer = MeosRuntime::bytes(r, {length});',
                    '    std::free(r);', '    return answer;'], none
        if sql == 'text':
            if rc == 'char*':
                return ['    return MeosRuntime::string(r);'], none
            if rc == 'const char*':
                # a name MEOS keeps, which the caller does not free
                return ['    if (r == nullptr)\n' + no_value(ABSENT), '    return MeosRuntime::bytes(r, std::strlen(r));'], none
            if rc == 'text*':
                self.t.fn('text_out')
                return ['    if (r == nullptr)\n' + no_value(ABSENT), '    size_t size = 0;',
                        '    char* w = text_out(r, &size);', '    std::free(r);', '    return MeosRuntime::string(w);'], none
            return None
        if sql in SQL_AS_TEXT:
            got = self.text_codec(sql)
            base = self.cj._base(f['returnType']['canonical'])
            if got is None or base != SQL_AS_TEXT[sql] or rc.endswith('**'):
                return None
            # the length a writer answers beside its string is not needed, the string being terminated
            fn = self.t.fn(got[1])
            sized = any(c_spelling(q['canonical']) == 'size_t*' for q in fn['params'])
            call = f'{fn["name"]}(r, &size)' if sized else f'{fn["name"]}(r)'
            size = ['    size_t size = 0;'] if sized else []
            if rc.endswith('*'):
                return ['    if (r == nullptr)\n' + no_value(ABSENT), *size, f'    char* w = {call};', '    std::free(r);',
                        '    return MeosRuntime::string(w);'], none
            return [*size, f'    return MeosRuntime::string({call});'], none
        if sql == 'timestamptz' and rc == 'TimestampTz':
            return ['    return MeosRuntime::number<uint64_t>(out, MeosRuntime::milliseconds(r));'], \
                'MeosRuntime::number<uint64_t>(out, uint64_t{})'
        if sql in SQL_SCALAR and rc in C_NUMBER:
            slot = SQL_SCALAR[sql][1]
            # a predicate MEOS answers as an int answers true for 1 alone, its error being -1
            value = 'r == 1' if (slot == 'bool' and rc == 'int') else f'static_cast<{slot}>(r)'
            return self.null_guard(f, rc) + [f'    return MeosRuntime::number<{slot}>(out, {value});'], \
                f'MeosRuntime::number<{slot}>(out, {slot}{{}})'
        return None

    def null_guard(self, f, rc):
        """The test answering no value where the PG wrapper returns NULL for a result `r` carried by value, the
        guard the catalog states for the wrapper (shape.nullableResult) as JMEOS's #_null_guard reads it: the
        maximum of the C type for a distance, a negative number for a three-valued predicate"""
        kind = self.cj._SENTINEL_GUARD.get((f.get('shape') or {}).get('nullableResult'))
        if kind == 'max' and rc != 'bool':
            return [f'    if (r == std::numeric_limits<{rc}>::max())\n' + no_value(ABSENT)]
        if kind == 'neg' and rc in ('int', 'int16_t', 'int32_t', 'int64_t'):
            return ['    if (r < 0)\n' + no_value(ABSENT)]
        return []

    def answers_none(self, f, value_out):
        """Whether the kernel of f may answer no value, which makes its result nullable: the value an out-parameter
        is not written in, the null pointer of a function whose PG wrapper returns NULL for one, or the by-value
        result its wrapper's guard tests"""
        if value_out:
            return True
        rc = c_spelling(f['returnType']['canonical'])
        if rc.endswith('*'):
            return (f.get('shape') or {}).get('nullableResult') in POINTER_NULL
        return bool(self.null_guard(f, rc))

    def default_argument(self, k, sql, p, literal, pre, post):
        """The C expression passing the default `literal` to parameter p for an argument of SQL type `sql` a
        shorter call leaves out; the literal is the one JMEOS's #_default_literal writes"""
        ctype = c_spelling(p['canonical'])
        if sql == 'text':
            if ctype == 'const char*':
                return literal
            if ctype in ('text*', 'const text*'):
                self.t.fn('cstring_to_text')
                pre.append(f'    text* t{k} = cstring_to_text({literal});')
                post.append(f'    std::free(t{k});')
                return f't{k}'
            if ctype in self.m.enum_parser:
                return f'{self.t.fn(self.m.enum_parser[ctype])["name"]}({literal})'
            return None
        if sql in SQL_AS_TEXT:
            base = ctype.replace('const ', '').replace('struct ', '').rstrip('*').strip()
            return self.text_argument(k, sql, ctype, base, literal, pre, post)
        if sql in SQL_SCALAR and ctype in C_NUMBER:
            return f'static_cast<{ctype}>({literal.rstrip("L")})'
        return None

    def signature(self, f, idx, name, args, ret, bound, sig, defaults):
        """The overloads and kernels of one SQL signature of f: the call stating every argument and each
        shorter call its trailing defaults allow, as JMEOS's #_default_variants derives them, its arguments
        paired with the C parameters as #_inputs pairs them; or the reason the signature is left out"""
        # a function a type's CREATE TYPE binds, which the dialect never names (the signature's typeSupport,
        # rule 3 of MobilityDB's doc/contributing/io/00-INDEX.md), as JMEOS's codegen_spark_udfs.type_support
        # leaves it out: its type's portable reader and writer are other signatures
        if sig.get('typeSupport'):
            return 'type support'
        vis, outs = self.m.visible(f)
        shape = f.get('shape') or {}
        # an out parameter answering the length of the result is passed a length the call ignores, but for
        # the length of an array answer (shape.arrayReturn), which the answer reads
        returned = ((shape.get('arrayReturn') or {}).get('lengthFrom') or {}).get('name') \
            if ret and ret.endswith('[]') else None
        # a bool+result function answers the value written to its one out parameter, its last parameter,
        # or no value where it answers false, as JMEOS's #_ret reads it
        value_out = outs[0] if (len(outs) == 1 and c_spelling(f['returnType']['canonical']) == 'bool'
                                and c_spelling(outs[0]['canonical']) != 'size_t*'
                                and f['params'][-1]['name'] == outs[0]['name']) else None
        if value_out:
            outs = []
        if [p for p in outs if c_spelling(p['canonical']) != 'size_t*' and p['name'] != returned]:
            return 'out parameters'
        # the length of an input array (shape.inputArrays) is read off the array, as #_inputs reads it
        # but the WKB a reader takes, which SqlModel.visible folds with its length into one value (#_byte_arrays)
        folded = self.cj._byte_arrays(f)
        arrays = {a['param']: a for a in shape.get('inputArrays') or [] if a['param'] not in folded}
        counts = {}
        for a in arrays.values():
            lf = a.get('lengthFrom') or {}
            if lf.get('kind') != 'param' or lf.get('name') not in {p['name'] for p in vis}:
                return 'array arguments'
            counts[lf['name']] = a['param']
        types = [self.nes_type(a) for a in args]
        rtype = self.nes_type(ret) if ret else None
        if None in types or rtype is None:
            missing = next(t for t, n in zip(list(args) + [ret], types + [rtype]) if n is None)
            return f'type {missing}'
        if len(args) > MAX_ARITY:
            return 'arity'
        if name.upper() in self.taken:
            return f'name {name} is a NebulaStream function'
        bound = {k: v for k, v in (bound or {}).items() if k in {p['name'] for p in vis}}
        walk = [i for i, p in enumerate(vis) if p['name'] not in bound and p['name'] not in counts]
        order = sig.get('sqlArgParams') or (f.get('shape') or {}).get('sqlArgParams')
        if order:
            at = {p['name']: i for i, p in enumerate(vis)}
            if set(order) <= set(at) and sorted(at[n] for n in order) == walk:
                walk = [at[n] for n in order]
        if len(walk) != len(args):
            return 'arity mismatch'
        why = None
        for variant in self.cj._default_variants(args, defaults, len(args)):
            left = len(variant) if variant else 0
            why = self.emit(f, idx, name, args, types, rtype, ret, vis, outs, bound, walk, variant or [], left,
                            arrays, counts, value_out) or why
        return why

    def emit(self, f, idx, name, args, types, rtype, ret, vis, outs, bound, walk, variant, left, arrays, counts,
             value_out=None):
        """The overload and kernel of the call of signature `idx` of f leaving its last `left` arguments to
        the defaults `variant`, as JMEOS's #_sql_overloads emits one eval per call; or the reason it is
        left out. The answer of a bool+result function is the value written to its out parameter
        `value_out`, answered as a result of the type it points to, or no value where the call answers
        false, as JMEOS's #_ret reads it"""
        stated = len(args) - left
        nes_args = tuple(t for t, _ in types[:stated])
        if any(o[0] == nes_args for o in self.overloads.get(name, [])):
            return 'same argument types as an earlier signature'
        call = [None] * len(vis)
        for i, p in enumerate(vis):
            if p['name'] in bound:
                call[i] = self.bound_literal(bound[p['name']], c_spelling(p['canonical']))
                if call[i] is None:
                    return 'bound literal'
        pre, post = [], []
        passed = {}
        for k, (i, sql) in enumerate(zip(walk, args)):
            if sql.endswith('[]') != (vis[i]['name'] in arrays):
                return f'array argument {sql} as {c_spelling(vis[i]["canonical"])}'
            if vis[i]['name'] in arrays:
                e = self.array_argument(k, sql, vis[i], pre) if k < stated else None
            elif k < stated:
                e = self.argument(k, sql, vis[i], pre, post)
            else:
                e = self.default_argument(k, sql, vis[i], variant[k - stated], pre, post)
            if e is None:
                return f'argument {sql} as {c_spelling(vis[i]["canonical"])}'
            call[i] = e
            passed[vis[i]['name']] = k
        for i, p in enumerate(vis):
            if p['name'] in counts:
                if counts[p['name']] not in passed:
                    return f'array {counts[p["name"]]} not passed'
                call[i] = f'v{passed[counts[p["name"]]]}.count()'
        for j, p in enumerate(outs):
            pre.append(f'    {c_spelling(p["canonical"])[:-1]} length{j} = 0;')
            call.append(f'&length{j}')
        if value_out:
            pre.append(f'    {c_spelling(value_out["canonical"])[:-1]} value{{}};')
            call.append('&value')
        length = 'length0' if outs else None
        # an array answer as long as an input array (stboxarr_round answers count boxes) reads the count
        # off that array, as the call passes it
        lf = ((f.get('shape') or {}).get('arrayReturn') or {}).get('lengthFrom') or {}
        if lf.get('kind') == 'param' and counts.get(lf.get('name')) in passed:
            length = f'v{passed[counts[lf["name"]]]}.count()'
        pointed = None
        if value_out:
            canonical = value_out['canonical'].rstrip()
            pointed = dict(f, returnType=dict(f['returnType'], canonical=canonical[:-1].rstrip()))
        got = self.answer(ret, pointed or f, length)
        if got is None:
            return f'result {ret} as {c_spelling(f["returnType"]["canonical"])}'
        answer, none = got
        self.t.fn(f['name'])
        key = f'Meos_{f["name"]}_{idx}' + (f'_{stated}' if left else '')
        params = ', '.join(f'int8_t* a{k}' for k in range(stated))
        body = [f'int8_t* {key}({params + ", " if params else ""}int8_t* out)', '{', '    MeosRuntime::initialized();']
        if 'MeosRuntime::number<' not in ''.join(answer) + none:
            body.append('    static_cast<void>(out);')
        body += [line.replace('@NONE@', none) for line in pre]
        body.append('    meos_errno_reset();')
        if value_out:
            body.append(f'    const bool found = {f["name"]}({", ".join(c for c in call if c is not None)});')
            body += post
            body.append(f'    MeosRuntime::raised("{f["name"]}");')
            body += ['    if (!found)\n' + no_value(ABSENT), '    auto r = value;']
        else:
            body.append(f'    auto r = {f["name"]}({", ".join(c for c in call if c is not None)});')
            body += post
            body.append(f'    MeosRuntime::raised("{f["name"]}");')
        body += answer
        body.append('}')
        none_answered = self.answers_none(f, value_out)
        self.kernels.append((key, '\n'.join(body), [pt for _, pt in types[:stated]], rtype[1], none_answered))
        self.overloads.setdefault(name, []).append((nes_args, rtype[0], key, none_answered))
        return None

    def composition(self, n, comp):
        """The overloads and kernels of composition n of the catalog (its top-level `compositions`), as
        codegen_jvm._composition_overload builds its eval: each argument operand read for the first function
        it reaches and passed through the MEOS functions of its `casts` in order, a `value` operand passed
        as the literal it binds, the function `call` called on them and its answer read as a signature's
        answer; a composition without `call` answers the last cast of its one operand. A composition
        answering rows, or restoring its answer to the type of an argument, is left out, its reason
        counted; or the reason the composition is left out"""
        if comp.get('retSet') or comp['ret'].endswith('[]'):
            return 'composition answering rows'
        if comp.get('restore'):
            return 'composition restoring its answer'
        operands = comp['operands']
        if 'call' not in comp:
            chain = list((operands[0] if len(operands) == 1 else {}).get('casts') or ())
            last = self.m.by_name.get(chain[-1]) if chain else None
            if last is None:
                return 'composition without a call'
            comp = dict(comp, call=chain[-1], operands=[dict(operands[0], casts=chain[:-1],
                                                              param=self.m.visible(last)[0][0]['name'])])
            operands = comp['operands']
        f = self.m.by_name.get(comp['call'])
        if f is None or f.get('api') == 'internal':
            return f'composition calling {comp["call"]}'
        args, name = comp['args'], comp['sqlName']
        types = [self.nes_type(a) for a in args]
        rtype = self.nes_type(comp['ret'])
        if None in types or rtype is None:
            missing = next(t for t, x in zip(list(args) + [comp['ret']], types + [rtype]) if x is None)
            return f'type {missing}'
        if len(args) > MAX_ARITY:
            return 'arity'
        if name.upper() in self.taken:
            return f'name {name} is a NebulaStream function'
        vis, outs = self.m.visible(f)
        if [p for p in outs if c_spelling(p['canonical']) != 'size_t*']:
            return 'out parameters'
        if (f.get('shape') or {}).get('inputArrays'):
            return 'array arguments'
        by_param = {o.get('param'): o for o in operands}
        why = None
        for variant in self.cj._default_variants(args, comp.get('argDefaults') or [], len(args)):
            left = len(variant) if variant else 0
            why = self.emit_composition(n, comp, f, name, args, types, rtype, vis, outs, by_param,
                                        variant or [], left) or why
        return why

    def emit_composition(self, n, comp, f, name, args, types, rtype, vis, outs, by_param, variant, left):
        """The overload and kernel of the call of composition n leaving its last `left` arguments to the
        defaults `variant`; or the reason it is left out. The answer of each cast is freed after the call,
        and before any later step answers no value."""
        stated = len(args) - left
        nes_args = tuple(t for t, _ in types[:stated])
        if any(o[0] == nes_args for o in self.overloads.get(name, [])):
            return 'same argument types as an earlier signature'
        pre, post, call, casted = [], [], [], []
        for p in vis:
            o = by_param.get(p['name'])
            e = None
            if o is not None and 'value' in o:
                e = self.bound_literal(str(o['value']).strip("'"), c_spelling(p['canonical']))
            elif o is not None and 'arg' in o and o['arg'] < len(args):
                k, chain = o['arg'], [self.m.by_name.get(c) for c in o.get('casts') or ()]
                if None in chain or any(len(self.m.visible(c)[0]) != 1 or self.m.visible(c)[1] for c in chain):
                    return f'composition cast of {p["name"]}'
                # the argument is read for the first function it reaches
                q = self.m.visible(chain[0])[0][0] if chain else p
                start = len(pre)
                e = (self.argument(k, args[k], q, pre, post) if k < stated
                     else self.default_argument(k, args[k], q, variant[k - stated], pre, post))
                for j, c in enumerate(chain if e is not None else ()):
                    self.t.fn(c['name'])
                    t = f'c{k}_{j}'
                    pre.append(f'    auto* {t} = {c["name"]}({e});')
                    casted.append(t)
                    pre.append(f'    if ({t} == nullptr)\n' + no_value('@NONE@'))
                    post.insert(0, f'    std::free({t});')
                    e = t
                # a step reading this argument answers no value after freeing the earlier casts
                held = casted[:len(casted) - len(chain)] if e is not None else casted
                for i in range(start, len(pre)):
                    if held:
                        frees = ''.join(f'        std::free({c});\n' for c in reversed(held))
                        pre[i] = pre[i].replace('        return @NONE@;', frees + '        return @NONE@;')
            if e is None:
                return f'composition operand {p["name"]}'
            call.append(e)
        for j, p in enumerate(outs):
            pre.append(f'    {c_spelling(p["canonical"])[:-1]} length{j} = 0;')
            call.append(f'&length{j}')
        got = self.answer(comp['ret'], f, 'length0' if outs else None)
        if got is None:
            return f'result {comp["ret"]} as {c_spelling(f["returnType"]["canonical"])}'
        answer, none = got
        self.t.fn(f['name'])
        key = f'Meos_composition{n}' + (f'_{stated}' if left else '')
        params = ', '.join(f'int8_t* a{k}' for k in range(stated))
        body = [f'int8_t* {key}({params + ", " if params else ""}int8_t* out)', '{', '    MeosRuntime::initialized();']
        if 'MeosRuntime::number<' not in ''.join(answer) + none:
            body.append('    static_cast<void>(out);')
        body += [line.replace('@NONE@', none) for line in pre]
        body.append('    meos_errno_reset();')
        body.append(f'    auto r = {f["name"]}({", ".join(call)});')
        body += post
        body.append(f'    MeosRuntime::raised("{f["name"]}");')
        body += answer
        body.append('}')
        none_answered = self.answers_none(f, None)
        self.kernels.append((key, '\n'.join(body), [pt for _, pt in types[:stated]], rtype[1], none_answered))
        self.overloads.setdefault(name, []).append((nes_args, rtype[0], key, none_answered))
        return None

    def build(self):
        """Every SQL signature of the catalog's public functions, as JMEOS's #_sql_overloads walks them, then
        every composition the catalog states, as it walks them after; an entry the catalog flags vendored
        left out as every binding leaves it out (the PostgreSQL and H3 code MobilityDB carries)"""
        keep = lambda f: (f.get('sqlfn') and not f.get('sqlfnBackingOnly') and f.get('api') != 'internal'  # noqa: E731
                          and not f.get('vendored'))
        for f in self.cat['functions']:
            if not keep(f):
                continue
            for idx, ((name, args, ret, defaults, bound), sig) in enumerate(
                    zip(self.m.signatures(f), f.get('sqlSignatures') or [])):
                if self.only is not None and name.lower() not in self.only:
                    self.leave('not in --functions')
                    continue
                why = self.signature(f, idx, name, args, ret, bound, sig, defaults)
                if why:
                    self.leave(why)
        for n, comp in enumerate(self.cat.get('compositions') or []):
            if self.only is not None and (comp.get('sqlName') or '').lower() not in self.only:
                self.leave('not in --functions')
                continue
            why = self.composition(n, comp)
            if why:
                self.leave(why)

    def logical_source(self):
        out = [LICENSE, '/* AUTO-GENERATED by tools/codegen/codegen_nebula_sql.py from the MEOS catalog -- do not edit by hand.',
               ' * Every MEOS function by its SQL name, each with the signatures the catalog states for it. */', '',
               '#include <array>', '#include <string_view>', '#include <utility>',
               '#include <span>', '#include <Functions/MeosLogicalFunction.hpp>', '',
               'namespace NES', '{', '', 'namespace', '{']
        for n, (name, overloads) in enumerate(sorted(self.overloads.items())):
            for o, (nes_args, _, _, _) in enumerate(overloads):
                quoted = ', '.join(f'"{a}"' for a in nes_args)
                out.append(f'constexpr std::array<std::string_view, {len(nes_args)}> arguments{n}_{o}{{{quoted}}};')
            rows = ', '.join(f'MeosOverload{{arguments{n}_{o}, "{r}", "{k}", {"true" if none else "false"}}}'
                             for o, (_, r, k, none) in enumerate(overloads))
            out.append(f'constexpr std::array<MeosOverload, {len(overloads)}> overloads{n}{{{rows}}};')
        out += ['}', '']
        rows = ',\n'.join(f'        MeosFunction{{"{name}", overloads{n}}}' for n, (name, _) in enumerate(sorted(self.overloads.items())))
        out += ['std::span<const MeosFunction> meosFunctions()', '{',
                f'    static constexpr std::array<MeosFunction, {len(self.overloads)}> functions{{{{', rows, '    }};',
                '    return functions;', '}', '']
        out.append('}')
        return '\n'.join(out) + '\n'

    def kernel_sources(self, headers):
        files = []
        for start in range(0, len(self.kernels), KERNELS_PER_FILE):
            chunk = self.kernels[start:start + KERNELS_PER_FILE]
            out = [LICENSE, '/* AUTO-GENERATED by tools/codegen/codegen_nebula_sql.py from the MEOS catalog -- do not edit by hand.',
                   ' * The kernels of the MEOS functions, one per SQL signature, and their physical functions. */', '',
                   '#include <cstdint>', '#include <cstdlib>', '#include <cstring>', '#include <string>', '#include <utility>',
                   '', 'extern "C" {', headers, '}', '',
                   '#include <any>', '#include <DataTypes/DataType.hpp>', '#include <Functions/MeosPhysicalFunction.hpp>',
                   '#include <Plugins/BuiltinPlugins.hpp>', '#include <Plugins/PluginDescriptor.hpp>',
                   '#include <MeosKernelRuntime.hpp>', '#include <PhysicalFunctionRegistry.hpp>', '',
                   'namespace NES', '{', '', 'namespace', '{']
            for _, src, _, _, _ in chunk:
                out += [src, '']
            out += ['void describe(PluginDescriptor& descriptor)', '{']
            for key, _, ptypes, rtype, none in chunk:
                types = ', '.join(f'DataType::Type::{t}' for t in ptypes)
                out += ['    descriptor.entries.push_back(EntryProvision{',
                        '        .registryClassName = "PhysicalFunctionRegistry",',
                        f'        .key = "{key}",',
                        '        .entry = std::any{PhysicalFunctionRegistry::EntryType{[](PhysicalFunctionRegistryArguments arguments) -> PhysicalFunction',
                        f'            {{ return MeosPhysicalFunction(MeosKernel{{&{key}}}, {{{types}}}, DataType::Type::{rtype}, '
                        f'{"true" if none else "false"}, '
                        'std::move(arguments.childFunctions), std::move(arguments.inputTypes), std::move(arguments.outputType)); }}}});']
            out += ['}', '',
                    '/// Static registration is the purpose of this initializer; it only stores a function pointer.',
                    '/// NOLINTNEXTLINE(bugprone-throwing-static-initialization)',
                    'const auto collected = []', '{', '    BuiltinPlugins::instance().addDescriber(&describe);',
                    '    return 0;', '}();', '', '}', '']
            out.append('}')
            files.append('\n'.join(out) + '\n')
        return files


class AggregateLayer:
    """The aggregates of the catalog's `aggregates` section over the types of the TypeLayer, as MobilityDuck's
    tools/codegen_duck_udfs.py #_agg_ops and #gen_aggregates write them: one operations struct per catalog
    entry, run by the MeosAggregate template of nes-plugins/MEOS/include/MeosAggregateRuntime.hpp, and one
    aggregate per name over its overloads. An argument is decoded as a function's is (FunctionLayer) and the
    result answered as a function's result is."""

    # The MEOS function answering the start timestamp of a temporal value, the order an aggregate with no
    # combine folds its rows in, as MobilityDuck's AGG_ORDER_KEY
    ORDER_KEY = 'temporal_start_timestamptz'

    def __init__(self, functions):
        self.f = functions
        self.t = functions.t
        self.m = functions.m
        self.by_name = {f['name']: f for f in functions.cat['functions']}
        self.overloads = {}   # name -> [(NebulaStream argument type, result type, key)]
        self.ops = []         # (key, C++ source, physical argument type)
        self.left = {}

    def leave(self, why):
        self.left[why] = self.left.get(why, 0) + 1

    def input(self, p, sql, k):
        """How SQL argument k, of type `sql`, reaches the C parameter p, as #_agg_input: (field, decode, call,
        free, literal type) with the row at row. The first argument is the one a MeosAggregationPhysicalFunction
        hands over, at a0; each other one is a query literal of the block (MeosRuntime::literal), of the
        literal type, the NebulaStream type it is written in. None where no rule passes it"""
        ctype = c_spelling(p['canonical'])
        base = ctype.replace('const ', '').replace('struct ', '').rstrip('*').strip()
        src = 'a0' if k == 0 else f'MeosRuntime::literal(block, {k - 1})'
        at = f'row.a{k}'
        # a value the call reads none of skips the row, releasing what the row's earlier arguments hold
        skip = f'\n        if ({at} == nullptr)\n        {{\n@RELEASE@            return false;\n        }}'
        if sql in self.m.codec:
            kind, dec = self.m.codec[sql][:2]
            if not ctype.endswith('*') and kind == 'bytes' and sql in self.m.sql_byvalue:
                # a value carried by value (a cell) is read by the decoder of its bytes codec into the C value
                # the call takes, as FunctionLayer.argument reads one (h3index_union_transfn takes uint64_t)
                vt = c_spelling(self.t.fn(dec)['returnType']['canonical'])
                if base != vt:
                    return None
                decode = (f'const MeosRuntime::Value v{k}{{{src}}};\n        if (v{k}.empty())\n        {{\n'
                          f'@RELEASE@            return false;\n        }}\n        {at} = {dec}(v{k}.bytes(), v{k}.size());')
                return (f'{ctype} a{k};', decode, at, '', 'VARSIZED')
            if not ctype.endswith('*'):
                return None
            if sql in self.m.image:
                decode = f'{at} = MeosRuntime::laid({src});'
            elif kind != 'bytes':
                # carried as the codec's string, decoded for the call
                self.t.fn(dec)
                decode = f'{at} = {dec}(MeosRuntime::text({src}).c_str());'
            else:
                return None
            return (f'void* a{k};', decode + skip, f'static_cast<{base}*>({at})', f'std::free({at});', 'VARSIZED')
        if sql == 'text':
            if ctype in ('text*', 'const text*'):
                self.t.fn('cstring_to_text')
                return (f'text* a{k};', f'{at} = cstring_to_text(MeosRuntime::text({src}).c_str());', at,
                        f'std::free({at});', 'VARSIZED')
            if ctype == 'const char*':
                return (f'char* a{k};', f'{at} = strdup(MeosRuntime::text({src}).c_str());', at, f'std::free({at});',
                        'VARSIZED')
            if ctype in self.m.enum_parser:
                parser = self.t.fn(self.m.enum_parser[ctype])['name']
                return (f'{ctype} a{k};', f'{at} = {parser}(MeosRuntime::text({src}).c_str());', at, '', 'VARSIZED')
            return None
        if sql in SQL_SCALAR and ctype in C_NUMBER:
            return (f'{ctype} a{k};', f'{at} = static_cast<{ctype}>(MeosRuntime::number<{SQL_SCALAR[sql][1]}>({src}));',
                    at, '', SQL_SCALAR[sql][0])
        if sql == 'timestamptz' and ctype == 'TimestampTz':
            # NebulaStream's timestamp, milliseconds from the Unix epoch, as FunctionLayer.argument reads it
            return (f'TimestampTz a{k};', f'{at} = MeosRuntime::timestamptz(MeosRuntime::number<uint64_t>({src}));',
                    at, '', 'UINT64')
        # a literal of a C type the catalog reads from text (typeEncodings[C].in: an interval), read by it
        enc = (self.f.cat.get('typeEncodings') or {}).get(base) or {}
        if k > 0 and ctype.endswith('*') and 'text' in (enc.get('decoders') or {}):
            reader = self.t.fn(enc['decoders']['text'])['name']
            aux = ''.join(f', {literal(x)}' for x in (enc.get('decoderAux') or {}).get('text') or [])
            return (f'{base}* a{k};', f'{at} = {reader}(MeosRuntime::text({src}).c_str(){aux});' + skip, at,
                    f'std::free({at});', 'VARSIZED')
        return None

    def entry(self, a):
        """The operations struct of catalog aggregate `a`, its overload added to its name, or the reason it is
        left out, as #_agg_ops"""
        roles = {r: (a.get(r) or {}).get('meos') for r in ('transition', 'combine', 'final')}
        args, ret, stype = a.get('args') or [], a['ret'], a['stype']
        name = a.get('altSqlName') or a['sqlName']
        if not args:
            return 'no argument'
        # the first argument is the aggregated field, of a NebulaStream type; the others are query literals
        first = self.f.nes_type(args[0])
        rtype = self.f.nes_type(ret)
        if first is None or rtype is None:
            return f'type {args[0] if first is None else ret}'
        if any(r and r not in self.by_name for r in roles.values()):
            return 'role not in the catalog'
        tf = self.by_name[roles['transition']]
        gathers = not roles['combine']
        if gathers and self.ORDER_KEY not in self.by_name:
            return f'no combine and no {self.ORDER_KEY}'
        params = tf.get('params') or []
        vis = params[1:]
        sig = next((s for s in tf.get('sqlSignatures') or [] if s.get('args') == [stype] + args), {})
        bound = {**((tf.get('shape') or {}).get('boundArgs') or {}), **(sig.get('boundArgs') or {})}
        bound = {n: v for n, v in bound.items() if n in {p['name'] for p in vis}}
        walk = [i for i, p in enumerate(vis) if p['name'] not in bound]
        order = sig.get('sqlArgParams') or (tf.get('shape') or {}).get('sqlArgParams')
        if order:
            at = {p['name']: i for i, p in enumerate(vis)}
            if set(order) <= set(at) and sorted(at[n] for n in order) == walk:
                walk = [at[n] for n in order]
        if len(walk) != len(args):
            return 'arity'
        call = [None] * len(vis)
        for i, p in enumerate(vis):
            if p['name'] in bound:
                call[i] = self.f.bound_literal(bound[p['name']], c_spelling(p['canonical']))
                if call[i] is None:
                    return f'bound {bound[p["name"]]}'
        fields, decodes, frees, literal_types = [], [], [], []
        for k, (i, sql) in enumerate(zip(walk, args)):
            got = self.input(vis[i], sql, k)
            if got is None:
                return f'argument {sql}/{c_spelling(vis[i]["canonical"])}'
            field, decode, call[i], free, ltype = got
            fields.append(field)
            decodes.append(decode.replace('@RELEASE@', ''.join(f'            {f}\n' for f in frees)))
            if free:
                frees.append(free)
            if k > 0:
                literal_types.append(ltype)
        if gathers and fields[0] != 'void* a0;':
            return 'no combine over a value of no temporal type'
        ff = self.by_name.get(roles['final']) if roles['final'] else None
        keeps = bool(ff and ff.get('params') and ff['params'][0]['canonical'].startswith('const '))
        stc = c_spelling(params[0]['canonical'])
        res = ff or tf
        rc = c_spelling(res['returnType']['canonical'])
        if not rc.endswith('*'):
            return f'result {rc}'
        answer = self.f.answer(ret, res)
        if answer is None:
            return f'result {ret} as {rc}'
        lines, _ = answer
        cast = lambda fn, i: f'static_cast<{c_spelling(fn["params"][i]["canonical"])}>'  # noqa: E731
        key = f'MeosAggregate_{name}_{len(self.overloads.get(name, []))}'
        for fn in (tf, ff):
            if fn:
                self.t.fn(fn['name'])
        L = [f'struct {key}Ops', '{', '    struct Row', '    {', *(f'        {f}' for f in fields), '    };',
             f'    static constexpr bool GATHERS = {"true" if gathers else "false"};',
             f'    static constexpr bool HAS_FINAL = {"true" if ff else "false"};',
             f'    static constexpr bool KEEPS = {"true" if keeps else "false"};',
             '    static bool Read(Row& row, int8_t* a0, int8_t* block)', '    {',
             *([] if len(args) > 1 else ['        static_cast<void>(block);']),
             *(f'        {d}' for d in decodes), '        return true;', '    }',
             '    static void* Transition(void* s, Row& row)', '    {',
             f'        return {tf["name"]}({cast(tf, 0)}(s){"".join(", " + c for c in call)});', '    }',
             '    static void Free(Row& row)', '    {',
             *((f'        {f}' for f in frees) if frees else ['        static_cast<void>(row);']), '    }']
        if ff:
            L += ['    static void* Final(void* s)', '    {', f'        return {ff["name"]}({cast(ff, 0)}(s));', '    }']
        else:
            L += ['    static void* Final(void* s)', '    {', '        return s;', '    }']
        L += ['    static void Release(void* s)', '    {', f'        {self.release(stc, ff, keeps)};', '    }']
        body = [line.replace('\n', '\n    ') for line in lines]
        L += ['    static int8_t* Write(void* v, int8_t* out)', '    {',
              f'        auto* r = static_cast<{rc.replace("const ", "")}>(v);']
        if 'MeosRuntime::number<' not in ''.join(lines):
            L.append('        static_cast<void>(out);')
        L += [f'    {line}' for line in body]
        L += ['    }']
        if gathers:
            self.t.fn(self.ORDER_KEY)
            L += ['    static int64_t Order(const Row& row)', '    {',
                  f'        return {self.ORDER_KEY}(static_cast<const Temporal*>(row.a0));', '    }']
        else:
            L += ['    static int64_t Order(const Row&)', '    {', '        return 0;', '    }']
        L += ['};', '']
        self.ops.append((key, '\n'.join(L), first[1], tuple(literal_types)))
        self.overloads.setdefault(name, []).append((first[0], tuple(literal_types), rtype[0], key))
        return None

    def method(self, ctype, oo):
        """The MEOS function the catalog's object model states as the method `oo` of the class of the C type
        (objectModel.classes.<C type>.methods[].ooName), as SkipList states free and Span states copy; None where
        it states none"""
        base = ctype.replace('const ', '').replace('struct ', '').rstrip('*').strip()
        cls = ((self.f.cat.get('objectModel') or {}).get('classes') or {}).get(base) or {}
        for m in cls.get('methods') or []:
            if m.get('ooName') == oo and m.get('function') in self.by_name:
                return self.t.fn(m['function'])['name']
        return None

    def release(self, stc, ff, keeps):
        """The statement releasing a state `s` of the C type stc without its result: the free of its type, else
        the free of the one block of memory a value of a type with a copy is, else as its final releases it, a
        final consuming its state"""
        free = self.method(stc, 'free')
        if free:
            return f'{free}(static_cast<{stc}>(s))'
        if ff and not keeps and not self.method(stc, 'copy'):
            return f'std::free({ff["name"]}(static_cast<{c_spelling(ff["params"][0]["canonical"])}>(s)))'
        return 'std::free(s)'

    def build(self, functions):
        """Every entry of the catalog's `aggregates` section, one overload per name and argument types, as
        #gen_aggregates walks them; an aggregate sharing its name with a function stops the generation, the
        parser taking a call of such a name over a field for the aggregate"""
        seen = set()
        for a in self.f.cat.get('aggregates') or []:
            name = a.get('altSqlName') or a['sqlName']
            key = (name.lower(), tuple(a.get('args') or []))
            if key in seen:
                continue
            why = self.entry(a)
            if why:
                self.leave(why)
                continue
            seen.add(key)
        clash = sorted(n for n in self.overloads if n.upper() in {f.upper() for f in functions} | self.f.taken)
        if clash:
            raise SystemExit(f'an aggregate and a function share a name: {", ".join(clash)}')

    def logical_source(self):
        """The table of the MEOS aggregates by name, each with its overloads, which the plugin registers
        (nes-plugins/MEOS/MeosLogicalRegistration.cpp), as #FunctionLayer.logical_source writes the table of
        the functions"""
        out = [LICENSE, '/* AUTO-GENERATED by tools/codegen/codegen_nebula_sql.py from the MEOS catalog -- do not edit by hand.',
               ' * Every MEOS aggregate by its name, each with the overloads the catalog states for it. */', '',
               '#include <array>', '#include <span>', '#include <string_view>',
               '#include <Aggregations/MeosAggregationLogicalFunction.hpp>', '',
               'namespace NES', '{', '', 'namespace', '{']
        for n, (name, overloads) in enumerate(sorted(self.overloads.items())):
            for o, (_, lits, _, _) in enumerate(overloads):
                quoted = ', '.join(f'"{t}"' for t in lits)
                out.append(f'constexpr std::array<std::string_view, {len(lits)}> literals{n}_{o}{{{quoted}}};')
            rows = ', '.join(f'MeosAggregateOverload{{"{a}", literals{n}_{o}, "{r}", "{k}"}}'
                             for o, (a, _, r, k) in enumerate(overloads))
            out.append(f'constexpr std::array<MeosAggregateOverload, {len(overloads)}> overloads{n}{{{rows}}};')
        out += ['}', '']
        rows = ',\n'.join(f'        MeosAggregate{{"{name}", overloads{n}}}' for n, (name, _) in enumerate(sorted(self.overloads.items())))
        out += ['std::span<const MeosAggregate> meosAggregates()', '{',
                f'    static constexpr std::array<MeosAggregate, {len(self.overloads)}> aggregates{{{{', rows, '    }};',
                '    return aggregates;', '}', '', '}']
        return '\n'.join(out) + '\n'

    def kernel_source(self, headers):
        """The operations of the MEOS aggregates, one per overload, and the physical aggregation of each, which
        the file describes to the plugin loader, as #FunctionLayer.kernel_sources describes the physical
        functions"""
        out = [LICENSE, '/* AUTO-GENERATED by tools/codegen/codegen_nebula_sql.py from the MEOS catalog -- do not edit by hand.',
               ' * The operations of the MEOS aggregates, one per overload, and their physical aggregations. */', '',
               '#include <any>', '#include <array>', '#include <cstdint>', '#include <cstdlib>', '#include <cstring>',
               '#include <string>', '#include <utility>', '', 'extern "C" {', headers, '}', '',
               '#include <Aggregations/MeosAggregationPhysicalFunction.hpp>', '#include <DataTypes/DataType.hpp>',
               '#include <Plugins/BuiltinPlugins.hpp>', '#include <Plugins/PluginDescriptor.hpp>',
               '#include <AggregationPhysicalFunctionRegistry.hpp>', '#include <MeosAggregateRuntime.hpp>',
               '#include <MeosKernelRuntime.hpp>', '', 'namespace NES', '{', '', 'namespace', '{']
        for key, src, _, lits in self.ops:
            types = ', '.join(f'DataType::Type::{t}' for t in lits)
            out += [src, f'constexpr std::array<DataType::Type, {len(lits)}> {key}Literals{{{types}}};',
                    f'using {key} = MeosRuntime::MeosAggregate<{key}Ops>;',
                    f'constexpr MeosAggregateKernels {key}Kernels{{&{key}::Initialize, &{key}::Update, &{key}::Combine, '
                    f'&{key}::Finish, {key}::StateSize}};', '']
        out += ['void describe(PluginDescriptor& descriptor)', '{']
        for key, _, ptype, _ in self.ops:
            out += ['    descriptor.entries.push_back(EntryProvision{',
                    '        .registryClassName = "AggregationPhysicalFunctionRegistry",',
                    f'        .key = "{key}",',
                    '        .entry = std::any{AggregationPhysicalFunctionRegistry::EntryType{'
                    '[](AggregationPhysicalFunctionRegistryArguments arguments) -> AggregationPhysicalFunctionRegistryReturnType',
                    f'            {{ return meosAggregation(std::move(arguments), DataType::Type::{ptype}, {key}Literals, {key}Kernels); }}}}}}}});']
        out += ['}', '',
                '/// Static registration is the purpose of this initializer; it only stores a function pointer.',
                '/// NOLINTNEXTLINE(bugprone-throwing-static-initialization)',
                'const auto collected = []', '{', '    BuiltinPlugins::instance().addDescriber(&describe);',
                '    return 0;', '}();', '', '}', '', '}']
        return '\n'.join(out) + '\n'


def nebula_function_names(root):
    """The names NebulaStream's own logical functions are registered under, read from the repository's CMakeLists:
    the KEY an add_registry_entry states, else its name, and the key of every add_extension_library of a
    LogicalFunction (cmake/ExtensionRegistrationUtil.cmake, the hand-written plugin functions)"""
    names = set()
    own = Path(root) / 'nes-plugins' / 'MEOS' / 'Generated'
    for cm in Path(root).glob('nes-*/**/CMakeLists.txt'):
        if own in cm.parents:
            continue
        text = cm.read_text()  # BINDING-HEADER-PARSE-OK: a CMakeLists' registration names, never a header
        names.update(mm.group(2) or mm.group(1) for mm in
                     re.finditer(r'add_registry_entry\(LogicalFunction\s+(\w+)(?:\s+KEY\s+(\w+))?', text))
        names.update(mm.group(1) for mm in re.finditer(r'add_extension_library\(\s*(\w+)\s+LogicalFunction\b', text))
    return names


@functools.cache
def clang_format():
    """The clang-format of the version scripts/format.sh requires (19 in NebulaStream), looked up as its
    #CLANG_FORMAT is, clang-format-19 first; the run stops where none is installed, since an unformatted
    plugin differs from the committed one, which scripts/format.sh keeps formatted"""
    for exe in (f'clang-format-{CLANG_FORMAT_VERSION}', 'clang-format'):
        path = shutil.which(exe)
        if path and f'version {CLANG_FORMAT_VERSION}' in subprocess.run([path, '--version'], capture_output=True, text=True).stdout:
            return path
    sys.exit(f'codegen_nebula_sql.py: clang-format {CLANG_FORMAT_VERSION} is required to format the generated C++, '
             'as scripts/format.sh formats every .cpp and .hpp; run the generator inside the development image')


def formatted(path, text):
    """The text of a .cpp or .hpp as clang-format writes it under the repository's .clang-format, which it
    finds from the path it is told the text has; any other file as it is"""
    if path.suffix not in ('.cpp', '.hpp'):
        return text
    run = subprocess.run([clang_format(), '--style=file', f'--assume-filename={path.resolve()}'],
                         input=text, capture_output=True, text=True, check=True)
    return run.stdout


def write_if_changed(path, text):
    """Write the file, formatted (#formatted), only where its content changes, so that a build recompiles
    only what a run changed"""
    text = formatted(path, text)
    if not path.exists() or path.read_text() != text:
        path.write_text(text)


def run(args):
    """The types, then the functions over them, as JMEOS's #run_flink_sql writes the value classes, then
    one function per SQL name with its overloads."""
    cat = load_catalog(args.catalog)
    cj = load_jvm_generator()
    layer = TypeLayer(cj, cat)
    sqls = sorted(layer.m.codec)
    # the MEOS types and `bytea`, the WKB a reader takes and a writer answers (TypeLayer.bytea_source)
    bodies = [layer.source(sql) for sql in sqls] + [layer.bytea_source()]
    type_header_set = set(layer.headers)

    # The functions, whose kernels include the headers of the functions they call; the types written after
    # them carry an array of each type some signature passes or answers an array of
    layer.headers = set()
    only = {n.strip().lower() for n in args.functions.split(',') if n.strip()} if args.functions else None
    functions = FunctionLayer(layer, cat, nebula_function_names(args.output_root), cj, only)
    functions.build()
    # the arrays of the SQL scalars, whose element codecs' headers the types include, the kernels' kept apart
    kernel_headers = layer.headers
    layer.headers = set()
    scalar_arrays = [layer.scalar_array_source(sql, functions.elements[sql]) for sql in sorted(functions.scalar_arrays)]
    type_headers = '\n'.join(f'#include <{h}>' for h in sorted(type_header_set | layer.headers))
    layer.headers = kernel_headers
    src = (LICENSE + PREAMBLE.replace('@HEADERS@', type_headers) + '\n'.join(bodies) + '\n'
           + '\n'.join(layer.array_source(sql) for sql in sorted(functions.arrays)) + '\n'
           + '\n'.join(scalar_arrays) + '\n'
           + '\n'.join(layer.table(sqls + ['bytea'], sorted(functions.arrays), sorted(functions.scalar_arrays))) + '\n')
    out = Path(args.output_root) / 'nes-plugins' / 'MEOS' / 'Generated' / 'DataTypes'
    out.mkdir(parents=True, exist_ok=True)
    write_if_changed(out / 'MeosDataTypes.cpp', src)
    # The MobilityDB commit of the catalog, the commit whose libmeos the generated code calls, which the
    # build of the plugin builds libmeos from
    commit = cat.get('sourceCommit')
    if not commit:
        sys.exit('codegen_nebula_sql: the catalog states no sourceCommit; generate it from a git checkout of MobilityDB')
    write_if_changed(Path(args.output_root) / 'nes-plugins' / 'MEOS' / 'MEOS_COMMIT', commit + '\n')
    cmake = [CMAKE_LICENSE,
             '# AUTO-GENERATED by tools/codegen/codegen_nebula_sql.py from the MEOS catalog -- do not edit by hand.',
             '# The MEOS types, each a data type of its own under its name in upper case, which',
             '# nes-plugins/MEOS/MeosLogicalRegistration.cpp registers.', '',
             'target_sources(nes-meos-logical PRIVATE MeosDataTypes.cpp)', '']
    write_if_changed(out / 'CMakeLists.txt', '\n'.join(cmake))
    print(f'codegen_nebula_sql: {len(sqls)} MEOS data types '
          f'({sum(1 for s in sqls if s in layer.m.image)} carried as their memory image) into {out}')
    out = Path(args.output_root) / 'nes-plugins' / 'MEOS' / 'Generated' / 'Functions'
    out.mkdir(parents=True, exist_ok=True)
    for old in out.glob('MeosKernels*.cpp'):
        old.unlink()
    write_if_changed(out / 'MeosLogicalFunctions.cpp', functions.logical_source())
    headers = '\n'.join(f'#include <{h}>' for h in sorted(layer.headers))
    kernel_files = functions.kernel_sources(headers)
    for i, src in enumerate(kernel_files):
        write_if_changed(out / f'MeosKernels{i}.cpp', src)
    cmake = [CMAKE_LICENSE,
             '# AUTO-GENERATED by tools/codegen/codegen_nebula_sql.py from the MEOS catalog -- do not edit by hand.',
             '# Each MEOS function is a logical function under its SQL name, which',
             '# nes-plugins/MEOS/MeosLogicalRegistration.cpp registers, and each of its SQL signatures a physical',
             '# function computed by its kernel, which its file of kernels registers.', '',
             'target_sources(nes-meos-logical PRIVATE MeosLogicalFunctions.cpp)',
             'target_sources(nes-meos-physical PRIVATE']
    cmake += [f'        MeosKernels{i}.cpp' for i in range(len(kernel_files))]
    cmake += [')', '']
    write_if_changed(out / 'CMakeLists.txt', '\n'.join(cmake))
    print(f'codegen_nebula_sql: {len(functions.overloads)} MEOS functions over {len(functions.kernels)} SQL signatures '
          f'into {out}')
    for why, n in sorted(functions.left.items(), key=lambda x: -x[1]):
        print(f'  left out {n:5d}  {why}')

    if not args.aggregates:
        print('codegen_nebula_sql: aggregates not generated (pass --aggregates once the MEOS aggregation runtime is ported)')
        return
    # The aggregates, whose operations include the headers of the roles they call
    layer.headers = set()
    aggregates = AggregateLayer(functions)
    aggregates.build(functions.overloads)
    out = Path(args.output_root) / 'nes-plugins' / 'MEOS' / 'Generated' / 'Aggregations'
    out.mkdir(parents=True, exist_ok=True)
    write_if_changed(out / 'MeosAggregations.cpp', aggregates.logical_source())
    headers = '\n'.join(f'#include <{h}>' for h in sorted(layer.headers))
    write_if_changed(out / 'MeosAggregationKernels.cpp', aggregates.kernel_source(headers))
    cmake = [CMAKE_LICENSE,
             '# AUTO-GENERATED by tools/codegen/codegen_nebula_sql.py from the MEOS catalog -- do not edit by hand.',
             '# Each MEOS aggregate is a logical aggregation under its name, which',
             '# nes-plugins/MEOS/MeosLogicalRegistration.cpp registers, and each of its overloads a physical',
             '# aggregation run by the MeosAggregate template over its operations, which its file registers.', '',
             'target_sources(nes-meos-logical PRIVATE MeosAggregations.cpp)',
             'target_sources(nes-meos-physical PRIVATE MeosAggregationKernels.cpp)', '']
    write_if_changed(out / 'CMakeLists.txt', '\n'.join(cmake))
    print(f'codegen_nebula_sql: {len(aggregates.overloads)} MEOS aggregates over {len(aggregates.ops)} overloads '
          f'into {out}')
    for why, n in sorted(aggregates.left.items(), key=lambda x: -x[1]):
        print(f'  left out {n:5d}  {why}')


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--catalog', required=True, help='meos-idl.json of the MEOS the build links')
    ap.add_argument('--output-root', required=True, help='the NebulaStream checkout')
    ap.add_argument('--functions', default=None,
                    help='comma-separated SQL names to generate (default: every function the catalog states)')
    ap.add_argument('--aggregates', action='store_true',
                    help='also generate the MEOS aggregates (needs the MEOS aggregation runtime)')
    run(ap.parse_args())


if __name__ == '__main__':
    sys.exit(main())
