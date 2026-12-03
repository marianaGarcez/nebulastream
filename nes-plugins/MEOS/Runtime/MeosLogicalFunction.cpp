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

#include <Functions/MeosLogicalFunction.hpp>

#include <algorithm>
#include <cstddef>
#include <deque>
#include <map>
#include <optional>
#include <ranges>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Serialization/LogicalFunctionReflection.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <ErrorHandling.hpp>

namespace NES
{

namespace
{
/// The same type, whatever the nullability of either. STRUCTs are nominal (Leo's extensible data types): two
/// STRUCTs are the same type when their names are, so a MEOS type never matches a structural type of the same
/// layout, nor another MEOS type
bool sameType(const DataType& left, const DataType& right)
{
    if (left.type != right.type)
    {
        return false;
    }
    return left.type != DataType::Type::STRUCT or left.structName == right.structName;
}
}

std::span<const MeosFunction> meosAllFunctions()
{
    /// The merged signatures are kept for the process, as the generated ones are, since a function keeps a span of them
    static const std::deque<std::vector<MeosOverload>> overloads = []
    {
        std::map<std::string_view, std::vector<MeosOverload>> merged;
        for (const auto table : {meosFunctions(), meosCustomFunctions()})
        {
            for (const auto& function : table)
            {
                merged[function.name].insert(merged[function.name].end(), function.overloads.begin(), function.overloads.end());
            }
        }
        std::deque<std::vector<MeosOverload>> kept;
        for (auto& [name, signatures] : merged)
        {
            kept.push_back(std::move(signatures));
        }
        return kept;
    }();
    static const std::vector<MeosFunction> functions = []
    {
        std::set<std::string_view> names;
        for (const auto table : {meosFunctions(), meosCustomFunctions()})
        {
            for (const auto& function : table)
            {
                names.insert(function.name);
            }
        }
        std::vector<MeosFunction> all;
        size_t i = 0;
        for (const auto name : names)
        {
            all.push_back(MeosFunction{name, overloads[i++]});
        }
        return all;
    }();
    return functions;
}

std::optional<MeosFunction> meosFunction(const std::string_view name)
{
    /// The table is in the order of the SQL names (tools/codegen/codegen_nebula_sql.py writes it sorted)
    const auto functions = meosAllFunctions();
    const auto found = std::ranges::lower_bound(functions, name, {}, &MeosFunction::name);
    if (found != functions.end() and found->name == name)
    {
        return *found;
    }
    return std::nullopt;
}

MeosLogicalFunction::MeosLogicalFunction(
    const std::string_view name, const std::span<const MeosOverload> overloads, std::vector<LogicalFunction> children)
    : name(name), overloads(overloads), children(std::move(children))
{
    /// An unreflected function's children carry their inferred types already
    chosen = chooseOverload();
    if (chosen)
    {
        dataType = answerType();
    }
}

std::optional<size_t> MeosLogicalFunction::chooseOverload() const
{
    if (std::ranges::any_of(children, [](const auto& child) { return child.getDataType().isType(DataType::Type::UNDEFINED); }))
    {
        return std::nullopt;
    }
    const auto argumentsMatch = [this](const MeosOverload& overload, const bool castNumbers)
    {
        if (overload.arguments.size() != children.size())
        {
            return false;
        }
        for (size_t i = 0; i < children.size(); ++i)
        {
            const auto childType = children[i].getDataType();
            const auto argumentType = DataTypeProvider::provideDataType(std::string(overload.arguments[i]));
            const bool same = sameType(childType, argumentType);
            const bool castable = castNumbers and childType.isNumeric() and argumentType.isNumeric();
            if (not same and not castable)
            {
                return false;
            }
        }
        return true;
    };
    for (const bool castNumbers : {false, true})
    {
        for (size_t i = 0; i < overloads.size(); ++i)
        {
            if (argumentsMatch(overloads[i], castNumbers))
            {
                return i;
            }
        }
    }
    return std::nullopt;
}

DataType MeosLogicalFunction::answerType() const
{
    const bool nullable
        = overloads[*chosen].answersNone or std::ranges::any_of(children, [](const auto& child) { return child.getDataType().nullable; });
    return DataTypeProvider::provideDataType(
        std::string(overloads[*chosen].result), nullable ? DataType::NULLABLE::IS_NULLABLE : DataType::NULLABLE::NOT_NULLABLE);
}

bool MeosLogicalFunction::operator==(const MeosLogicalFunction& rhs) const
{
    return name == rhs.name and chosen == rhs.chosen and children == rhs.children;
}

std::string MeosLogicalFunction::explain(ExplainVerbosity verbosity) const
{
    return fmt::format(
        "{}({})",
        name,
        fmt::join(children | std::views::transform([verbosity](const auto& child) { return child.explain(verbosity); }), ", "));
}

DataType MeosLogicalFunction::getDataType() const
{
    return dataType;
}

LogicalFunction MeosLogicalFunction::withInferredDataType(const Schema<Field, Unordered>& schema) const
{
    auto copy = *this;
    copy.children.clear();
    for (const auto& child : children)
    {
        copy.children.push_back(child.withInferredDataType(schema));
    }
    copy.chosen = copy.chooseOverload();
    if (not copy.chosen)
    {
        throw FunctionNotImplemented(
            "{} takes no arguments of types ({})",
            name,
            fmt::join(
                copy.children | std::views::transform([](const auto& child) { return fmt::format("{}", child.getDataType()); }), ", "));
    }
    copy.dataType = copy.answerType();
    return copy;
}

std::vector<LogicalFunction> MeosLogicalFunction::getChildren() const
{
    return children;
}

MeosLogicalFunction MeosLogicalFunction::withChildren(const std::vector<LogicalFunction>& children) const
{
    auto copy = *this;
    copy.children = children;
    copy.chosen = copy.chooseOverload();
    if (copy.chosen)
    {
        copy.dataType = copy.answerType();
    }
    return copy;
}

std::string_view MeosLogicalFunction::getType() const
{
    return chosen ? overloads[*chosen].physicalFunction : name;
}

Reflected Reflector<MeosLogicalFunction>::operator()(const MeosLogicalFunction& function, const ReflectionContext& context) const
{
    return context.reflect(
        detail::ReflectedMeosLogicalFunction{.name = std::string(function.getName()), .children = function.getChildren()});
}

MeosLogicalFunction Unreflector<MeosLogicalFunction>::operator()(const Reflected& reflected, const ReflectionContext& context) const
{
    auto [name, children] = context.unreflect<detail::ReflectedMeosLogicalFunction>(reflected);
    /// The name the function keeps is the catalog's, of static storage as its signatures are
    const auto function = meosFunction(name);
    if (not function)
    {
        throw CannotDeserialize("{} is not a MEOS function", name);
    }
    return MeosLogicalFunction{function->name, function->overloads, std::move(children)};
}

}
