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

/// The aggregates over MEOS values written by hand, the catalog stating no such aggregate: stayLocationsAgg and
/// clusterDBSCANAgg. They are called, chosen and lowered as the generated aggregates are; their operations are in
/// Runtime/MeosCustomAggregationKernels.cpp.

#include <array>
#include <span>
#include <string_view>
#include <Aggregations/MeosAggregationLogicalFunction.hpp>

namespace NES
{

namespace
{
constexpr std::array<std::string_view, 2> clusterLiterals{"FLOAT64", "INT32"};
constexpr std::array<std::string_view, 2> stayLiterals{"FLOAT64", "FLOAT64"};
constexpr std::array<std::string_view, 3> stayGapLiterals{"FLOAT64", "FLOAT64", "FLOAT64"};

constexpr std::array clusterOverloads{MeosAggregateOverload{"TGEOMPOINT", clusterLiterals, "TINT", "MeosAggregate_clusterDBSCANAgg_0"}};
constexpr std::array stayOverloads{
    MeosAggregateOverload{"TGEOMPOINT", stayLiterals, "TGEOMPOINT", "MeosAggregate_stayLocationsAgg_0"},
    MeosAggregateOverload{"TGEOMPOINT", stayGapLiterals, "TGEOMPOINT", "MeosAggregate_stayLocationsAgg_1"}};
}

std::span<const MeosAggregate> meosCustomAggregates()
{
    static constexpr std::array aggregates{
        MeosAggregate{"clusterDBSCANAgg", clusterOverloads}, MeosAggregate{"stayLocationsAgg", stayOverloads}};
    return aggregates;
}

}
