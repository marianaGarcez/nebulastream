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

/// The kernels of the functions of Runtime/MeosCustomFunctions.cpp, called by a MeosPhysicalFunction as the generated
/// ones are.

#include <any>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <utility>
#include <vector>

extern "C" {
#include <meos.h>
#include <meos_geo.h>
}

#include <DataTypes/DataType.hpp>
#include <Functions/MeosPhysicalFunction.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Plugins/BuiltinPlugins.hpp>
#include <Plugins/PluginDescriptor.hpp>
#include <ErrorHandling.hpp>
#include <MeosKernelRuntime.hpp>
#include <PhysicalFunctionRegistry.hpp>

namespace NES
{

namespace
{
/// A TemporalPoint {lon: FLOAT64, lat: FLOAT64, ts: UINT64} as a VECTOR lays it: its fields one after the other
constexpr size_t TEMPORAL_POINT_SIZE = (2 * sizeof(double)) + sizeof(uint64_t);

/// The TGEOMPOINT of the points of a TemporalPointSequence, in the order the sequence holds them (TEMPORAL_SEQUENCE
/// sorts them by time): a linear sequence of planar points (SRID 0), normalized as appendInstantAgg's is. An empty
/// sequence is no value; two points at one time are an error MEOS raises.
int8_t* tgeompointOfTemporalPointSequence(int8_t* a0, int8_t* out)
{
    MeosRuntime::initialized();
    static_cast<void>(out);
    const auto size = static_cast<size_t>(MeosRuntime::lengthOf(a0));
    const int8_t* points = MeosRuntime::contentOf(a0);
    const size_t count = size / TEMPORAL_POINT_SIZE;
    if (count == 0)
    {
        return MeosRuntime::absent();
    }
    std::vector<TInstant*> instants;
    instants.reserve(count);
    const auto release = [&instants]
    {
        for (auto* instant : instants)
        {
            std::free(instant);
        }
    };
    meos_errno_reset();
    for (size_t i = 0; i < count; ++i)
    {
        double lon = 0;
        double lat = 0;
        uint64_t ts = 0;
        const int8_t* point = points + (i * TEMPORAL_POINT_SIZE);
        std::memcpy(&lon, point, sizeof(lon));
        std::memcpy(&lat, point + sizeof(double), sizeof(lat));
        std::memcpy(&ts, point + (2 * sizeof(double)), sizeof(ts));
        GSERIALIZED* geometry = geompoint_make2d(0, lon, lat);
        TInstant* instant = geometry == nullptr ? nullptr : tpointinst_make(geometry, MeosRuntime::timestamptz(ts));
        std::free(geometry);
        if (instant == nullptr)
        {
            release();
            MeosRuntime::raised("tpointinst_make");
            return MeosRuntime::absent();
        }
        instants.push_back(instant);
    }
    TSequence* sequence = tsequence_make(instants.data(), static_cast<int>(count), true, true, LINEAR, true);
    release();
    MeosRuntime::raised("tsequence_make");
    if (sequence == nullptr)
    {
        return MeosRuntime::absent();
    }
    return MeosRuntime::image(
        sequence, static_cast<size_t>(temporal_mem_size(static_cast<const Temporal*>(static_cast<const void*>(sequence)))));
}

void describe(PluginDescriptor& descriptor)
{
    descriptor.entries.push_back(EntryProvision{
        .registryClassName = "PhysicalFunctionRegistry",
        .key = "MeosCustom_tgeompoint_TemporalPointSequence",
        .entry = std::any{PhysicalFunctionRegistry::EntryType{
            [](PhysicalFunctionRegistryArguments arguments) -> PhysicalFunction
            {
                return MeosPhysicalFunction(
                    MeosKernel{&tgeompointOfTemporalPointSequence},
                    {DataType::Type::VARSIZED},
                    DataType::Type::VARSIZED,
                    true,
                    std::move(arguments.childFunctions),
                    std::move(arguments.inputTypes),
                    std::move(arguments.outputType));
            }}}});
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
