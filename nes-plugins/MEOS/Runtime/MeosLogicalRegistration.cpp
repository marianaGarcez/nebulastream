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

/// The MEOS types, functions and aggregates registered with the logical operators: each type as the nominal STRUCT carrying it
/// (MeosRegistration.hpp), each function as the logical function of its SQL name and its unreflection under every
/// name its type is reflected as. The entries are described to the plugin loader as the glue of an
/// add_registry_entry describes its one entry (cmake/RuntimeRegistrationUtil.cmake).
///
/// Ported from MobilityNebula's nes-plugins/MEOS/MeosLogicalRegistration.cpp. Not yet ported: the value
/// serializers of the types' text (this branch has no ValueSerializerRegistry until it is rebased onto main, where
/// Leo's serializers live).

#include <any>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <Aggregations/MeosAggregationLogicalFunction.hpp>
#include <DataTypes/DataType.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Functions/MeosLogicalFunction.hpp>
#include <Plugins/BuiltinPlugins.hpp>
#include <Plugins/PluginDescriptor.hpp>
#include <Util/Reflection.hpp>
#include <AggregationLogicalFunctionRegistry.hpp>
#include <AggregationLogicalFunctionUnreflectionRegistry.hpp>
#include <DataTypeRegistry.hpp>
#include <ErrorHandling.hpp>
#include <LogicalFunctionRegistry.hpp>
#include <LogicalFunctionUnreflectionRegistry.hpp>
#include <MeosRegistration.hpp>

namespace NES
{

namespace
{

void describe(PluginDescriptor& descriptor)
{
    for (const auto& type : meosTypes())
    {
        descriptor.entries.push_back(
            EntryProvision{
                .registryClassName = "DataTypeRegistry",
                .key = std::string{type.name},
                .entry = std::any{DataTypeRegistry::EntryType{[name = type.name](const DataTypeRegistryArguments arguments)
                                                              { return meosStructType(name, arguments.nullable); }}}});
    }

    const auto unreflect = [](const Reflected& data, const ReflectionContext& context) -> LogicalFunction
    { return context.unreflect<MeosLogicalFunction>(data); };
    for (const auto& function : meosAllFunctions())
    {
        descriptor.entries.push_back(
            EntryProvision{
                .registryClassName = "LogicalFunctionRegistry",
                .key = std::string{function.name},
                .entry = std::any{LogicalFunctionRegistry::EntryType{
                    [function](LogicalFunctionRegistryArguments arguments) -> LogicalFunction
                    { return MeosLogicalFunction{function.name, function.overloads, std::move(arguments.children)}; }}}});
        /// A function is reflected as its SQL name until its signature is chosen, then as the signature's physical function
        std::set<std::string_view> reflectedAs{function.name};
        for (const auto& overload : function.overloads)
        {
            reflectedAs.insert(overload.physicalFunction);
        }
        for (const auto key : reflectedAs)
        {
            descriptor.entries.push_back(
                EntryProvision{
                    .registryClassName = "LogicalFunctionUnreflectionRegistry",
                    .key = std::string{key},
                    .entry = std::any{LogicalFunctionUnreflectionRegistry::EntryType{unreflect}}});
        }
    }

    /// The MEOS aggregates, each a windowed aggregation under its name, over one field and the constants after it
    /// (`appendInstantAgg(field)`, `appendInstantAgg(field, VARSIZED('Linear'))`); the parser reaches them through its
    /// fallback to the AggregationLogicalFunctionRegistry for a name no scalar function takes
    const auto unreflectAggregation = [](const Reflected& data, const ReflectionContext& context) -> WindowAggregationLogicalFunction
    { return context.unreflect<MeosAggregationLogicalFunction>(data); };
    const auto describeAggregate = [&](const MeosAggregate& aggregate)
    {
        descriptor.entries.push_back(
            EntryProvision{
                .registryClassName = "AggregationLogicalFunctionRegistry",
                .key = std::string{aggregate.name},
                .entry = std::any{AggregationLogicalFunctionRegistry::EntryType{
                    [aggregate](AggregationLogicalFunctionRegistryArguments arguments) -> AggregationLogicalFunctionRegistryReturnType
                    {
                        if (arguments.on.size() != 1)
                        {
                            throw CannotDeserialize("{} takes one field, but got {}", aggregate.name, arguments.on.size());
                        }
                        return MeosAggregationLogicalFunction{
                            aggregate.name, aggregate.overloads, arguments.on.at(0), std::move(arguments.literals)};
                    }}}});
        /// An aggregation is reflected as its name until its overload is chosen, then as the overload's physical
        /// aggregation, as a function is
        std::set<std::string_view> reflectedAs{aggregate.name};
        for (const auto& overload : aggregate.overloads)
        {
            reflectedAs.insert(overload.physicalAggregation);
        }
        for (const auto key : reflectedAs)
        {
            descriptor.entries.push_back(
                EntryProvision{
                    .registryClassName = "AggregationLogicalFunctionUnreflectionRegistry",
                    .key = std::string{key},
                    .entry = std::any{AggregationLogicalFunctionUnreflectionRegistry::EntryType{unreflectAggregation}}});
        }
    };
    for (const auto aggregates : {meosAggregates(), meosCustomAggregates()})
    {
        for (const auto& aggregate : aggregates)
        {
            describeAggregate(aggregate);
        }
    }
}

/// Static registration is the purpose of this initializer; it only stores a function pointer.
/// NOLINTNEXTLINE(bugprone-throwing-static-initialization)
const auto collected = []
{
    BuiltinPlugins::instance().addDescriber(&describe);
    return 0;
}();

}

}
