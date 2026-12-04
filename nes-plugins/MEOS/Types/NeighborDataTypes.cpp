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

#include <NeighborDataType.hpp>
#include <NeighborPairDataType.hpp>
#include <NeighborPairsDataType.hpp>
#include <NeighborsDataType.hpp>

#include <string>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <DataTypeRegistry.hpp>

/// The candidates and answers of TOP_K, the k nearest of a window (Aggregations/TopKAggregationPhysicalFunction.hpp): a
/// Neighbor is a distance and the id of what lies at it, a NeighborPair a distance and the ids of the two things it lies
/// between; Neighbors and NeighborPairs are the k nearest of a window, nearest first. The distance comes first, as TOP_K
/// ranks a candidate by its first field.
namespace NES
{
namespace
{
DataType number(const DataType::Type type)
{
    return DataTypeProvider::provideDataType(type, DataType::NULLABLE::NOT_NULLABLE);
}

DataType listOf(const char* element, const char* field, const char* name, const DataType::NULLABLE nullable)
{
    std::vector<std::pair<std::string, DataType>> fields;
    fields.emplace_back(field, DataType{DataType::Type::VECTOR, DataType::NULLABLE::NOT_NULLABLE, DataTypeProvider::provideDataType(element)});
    return DataType{DataType::Type::STRUCT, nullable, std::string{name}, std::move(fields)};
}
}

DataTypeRegistryReturnType provideNeighborDataType(DataTypeRegistryArguments args)
{
    std::vector<std::pair<std::string, DataType>> fields;
    fields.emplace_back("distance", number(DataType::Type::FLOAT64));
    fields.emplace_back("id", number(DataType::Type::UINT64));
    return DataType{DataType::Type::STRUCT, args.nullable, std::string{"Neighbor"}, std::move(fields)};
}

DataTypeRegistryReturnType provideNeighborPairDataType(DataTypeRegistryArguments args)
{
    std::vector<std::pair<std::string, DataType>> fields;
    fields.emplace_back("distance", number(DataType::Type::FLOAT64));
    fields.emplace_back("id1", number(DataType::Type::UINT64));
    fields.emplace_back("id2", number(DataType::Type::UINT64));
    return DataType{DataType::Type::STRUCT, args.nullable, std::string{"NeighborPair"}, std::move(fields)};
}

DataTypeRegistryReturnType provideNeighborsDataType(DataTypeRegistryArguments args)
{
    return listOf("Neighbor", "neighbors", "Neighbors", args.nullable);
}

DataTypeRegistryReturnType provideNeighborPairsDataType(DataTypeRegistryArguments args)
{
    return listOf("NeighborPair", "pairs", "NeighborPairs", args.nullable);
}
}
