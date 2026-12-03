/*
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

#pragma once

#include <cstddef>
#include <span>
#include <string>
#include <string_view>
#include <vector>
#include <DataTypes/DataType.hpp>

/// The MEOS types and functions as the catalog states them, in the tables tools/codegen/codegen_nebula_sql.py
/// writes (nes-plugins/MEOS/Generated/), which the plugin registers with the plugin loader.
///
/// A MEOS type is a nominal STRUCT with one field, `meos`, holding the value's bytes (its memory image where
/// the catalog states one, else its codec's form), the same pattern as the Timestamp type of Leo's extensible
/// data types: STRUCT "TGEOMPOINT" { meos: VARSIZED NOT NULL }. Being nominal, two MEOS types never mix, and
/// a MEOS type never mixes with a structural type of the same layout.
namespace NES
{

/// The name of the single field of every MEOS type
inline constexpr std::string_view MEOS_FIELD = "meos";

/// A MEOS type: the name of the STRUCT carrying it, and the functions writing and reading its text
struct MeosType
{
    std::string_view name;
    std::string (*toText)(std::span<const std::byte>);
    std::vector<std::byte> (*fromText)(std::string_view);
};

/// Every MEOS type, and `bytea`, the WKB a reader takes and a writer answers
std::span<const MeosType> meosTypes();

/// The STRUCT carrying the MEOS type of the given name
inline DataType meosStructType(const std::string_view name, const DataType::NULLABLE nullable)
{
    std::vector<std::pair<std::string, DataType>> fields;
    fields.emplace_back(std::string{MEOS_FIELD}, DataType{DataType::Type::VARSIZED, DataType::NULLABLE::NOT_NULLABLE});
    return DataType{DataType::Type::STRUCT, nullable, std::string{name}, std::move(fields)};
}

/// Whether the data type is the STRUCT carrying a MEOS type (one VARSIZED field named `meos`)
inline bool isMeosStructType(const DataType& type)
{
    return type.type == DataType::Type::STRUCT and type.fields.size() == 1 and type.fields[0].first == MEOS_FIELD
        and type.fields[0].second.type == DataType::Type::VARSIZED;
}

}
