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
#include <cstdint>
#include <string_view>
#include <DataTypes/DataType.hpp>
#include <AggregationLogicalFunctionRegistry.hpp>

namespace NES
{

/// TOP_K(candidate, k): the k candidates of a window with the smallest distance, nearest first, as MobilityNebula's
/// KNN_AGG(distance, id, k) keeps them. A candidate is a Neighbor(distance, id), answered as Neighbors, or a
/// NeighborPair(distance, id1, id2), answered as NeighborPairs; every candidate is kept as it comes, so an id may appear
/// more than once, and ties are broken by the ids so that the answer does not depend on the order rows arrive in.
class TopKAggregationLogicalFunction final
{
public:
    TopKAggregationLogicalFunction(AggregationFieldAccess inputFunction, uint64_t k);

    [[nodiscard]] TopKAggregationLogicalFunction withInferredType(const Schema<Field, Unordered>& schema) const;
    [[nodiscard]] static std::string_view getName() noexcept;
    [[nodiscard]] DataType getAggregateType() const;
    [[nodiscard]] static bool shallIncludeNullValues() noexcept;
    [[nodiscard]] AggregationFieldAccess getInputFunction() const;
    [[nodiscard]] LogicalScalarFunctions getScalarFunctions() const;
    [[nodiscard]] std::string explain(ExplainVerbosity verbosity) const;
    [[nodiscard]] bool operator==(const TopKAggregationLogicalFunction& other) const;
    [[nodiscard]] uint64_t getK() const { return k; }

    static AggregationLogicalFunctionRegistryReturnType create(AggregationLogicalFunctionRegistryArguments arguments);

    /// The most candidates TOP_K keeps per window and key, which bounds the state of each
    static constexpr uint64_t MAX_K = 1000;

private:
    AggregationFieldAccess inputFunction;
    uint64_t k;
    LogicalScalarFunctions scalarFunctions;
    DataType aggregateType;
    static constexpr std::string_view NAME = "TOP_K";
};

namespace detail
{
struct ReflectedTopKAggregationLogicalFunction
{
    AggregationFieldAccess inputFunction;
    uint64_t k{0};
};
}

template <>
struct Reflector<TopKAggregationLogicalFunction>
{
    Reflected operator()(const TopKAggregationLogicalFunction& function, const ReflectionContext& context) const;
};

template <>
struct Unreflector<TopKAggregationLogicalFunction>
{
    TopKAggregationLogicalFunction operator()(const Reflected& reflected, const ReflectionContext& context) const;
};
}

template <>
struct std::hash<NES::TopKAggregationLogicalFunction>
{
    size_t operator()(const NES::TopKAggregationLogicalFunction& aggregationFunction) const noexcept;
};

static_assert(NES::WindowAggregationFunctionConcept<NES::TopKAggregationLogicalFunction>);
