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

#include <TopKAggregationLogicalFunction.hpp>

#include <cstddef>
#include <cstdint>
#include <exception>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Operators/Windows/Aggregations/WindowAggregationLogicalFunction.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Serialization/LogicalFunctionReflection.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <fmt/format.h>
#include <folly/hash/Hash.h>
#include <AggregationLogicalFunctionRegistry.hpp>
#include <ErrorHandling.hpp>

namespace NES
{
namespace
{
/// The answer of TOP_K over candidates of the type: the list of them
std::string answerOf(const std::string& candidate)
{
    if (candidate == "Neighbor")
    {
        return "Neighbors";
    }
    if (candidate == "NeighborPair")
    {
        return "NeighborPairs";
    }
    return {};
}
}

TopKAggregationLogicalFunction::TopKAggregationLogicalFunction(AggregationFieldAccess inputFunction, const uint64_t k)
    : inputFunction(std::move(inputFunction)), k(k)
{
    if (k == 0 or k > MAX_K)
    {
        throw UnsupportedQuery("{} keeps between 1 and {} candidates, not {}", NAME, MAX_K, k);
    }
    /// The answer as the input states it; an input not inferred yet is a Neighbor until inferred
    const auto structName = std::visit([](const auto& input) -> std::string { return input->getDataType().structName; }, this->inputFunction);
    const auto answer = answerOf(structName);
    aggregateType = DataTypeProvider::provideDataType(answer.empty() ? "Neighbors" : answer, DataType::NULLABLE::NOT_NULLABLE);
}

std::string_view TopKAggregationLogicalFunction::getName() noexcept
{
    return NAME;
}

DataType TopKAggregationLogicalFunction::getAggregateType() const
{
    return aggregateType;
}

bool TopKAggregationLogicalFunction::shallIncludeNullValues() noexcept
{
    return false;
}

AggregationFieldAccess TopKAggregationLogicalFunction::getInputFunction() const
{
    return inputFunction;
}

LogicalScalarFunctions TopKAggregationLogicalFunction::getScalarFunctions() const
{
    return scalarFunctions;
}

std::string TopKAggregationLogicalFunction::explain(ExplainVerbosity verbosity) const
{
    if (verbosity == ExplainVerbosity::Short)
    {
        return fmt::format("{}({})", NAME, k);
    }
    auto inputExplain = std::visit([verbosity](const auto& input) { return input->explain(verbosity); }, inputFunction);
    return fmt::format("{}({}, {})", NAME, inputExplain, k);
}

bool TopKAggregationLogicalFunction::operator==(const TopKAggregationLogicalFunction& other) const
{
    return inputFunction == other.inputFunction and k == other.k;
}

TopKAggregationLogicalFunction TopKAggregationLogicalFunction::withInferredType(const Schema<Field, Unordered>& schema) const
{
    auto newInputFunction = inferFieldAccess(inputFunction, schema);
    if (answerOf(newInputFunction->getDataType().structName).empty())
    {
        throw UnsupportedQuery(
            "{} ranks Neighbor(distance, id) or NeighborPair(distance, id1, id2) values, but field {} has type {}.",
            NAME,
            newInputFunction->getField().getLastName(),
            newInputFunction->getDataType());
    }
    return TopKAggregationLogicalFunction{newInputFunction, k};
}

Reflected Reflector<TopKAggregationLogicalFunction>::operator()(const TopKAggregationLogicalFunction& function, const ReflectionContext& context) const
{
    return context.reflect(detail::ReflectedTopKAggregationLogicalFunction{.inputFunction = function.getInputFunction(), .k = function.getK()});
}

TopKAggregationLogicalFunction
Unreflector<TopKAggregationLogicalFunction>::operator()(const Reflected& reflected, const ReflectionContext& context) const
{
    auto [inputFunction, k] = context.unreflect<detail::ReflectedTopKAggregationLogicalFunction>(reflected);
    return TopKAggregationLogicalFunction{std::move(inputFunction), k};
}

AggregationLogicalFunctionRegistryReturnType TopKAggregationLogicalFunction::create(AggregationLogicalFunctionRegistryArguments arguments)
{
    if (arguments.on.size() != 1 or arguments.literals.size() != 1)
    {
        throw UnsupportedQuery("{} takes a candidate and the number k of candidates to keep, as in TOP_K(Neighbor(distance, id), 3)", NAME);
    }
    const auto constant = arguments.literals.front().tryGetAs<ConstantValueLogicalFunction>();
    if (not constant)
    {
        throw UnsupportedQuery("the k of {} is a constant number", NAME);
    }
    auto text = constant->get().getConstantValue();
    if (text.size() >= 2 and text.front() == '\'' and text.back() == '\'')
    {
        text = text.substr(1, text.size() - 2);
    }
    uint64_t k = 0;
    try
    {
        size_t read = 0;
        k = std::stoull(text, &read);
        if (read != text.size())
        {
            throw std::invalid_argument(text);
        }
    }
    catch (const std::exception&)
    {
        throw UnsupportedQuery("the k of {} is a whole number, not {}", NAME, text);
    }
    return TopKAggregationLogicalFunction{arguments.on.at(0), k};
}
}

size_t std::hash<NES::TopKAggregationLogicalFunction>::operator()(const NES::TopKAggregationLogicalFunction& aggregationFunction) const noexcept
{
    return folly::hash::hash_combine(aggregationFunction.getInputFunction(), aggregationFunction.getK(), NES::TopKAggregationLogicalFunction::getName());
}
