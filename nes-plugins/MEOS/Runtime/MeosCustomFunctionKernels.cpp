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
#include <array>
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
/// A TemporalPoint {lon: FLOAT64, lat: FLOAT64, ts: UINT64} as a STRUCT and a VECTOR lay it: its fields one after the other
constexpr size_t TEMPORAL_POINT_SIZE = (2 * sizeof(double)) + sizeof(uint64_t);

/// Leo's points are longitude and latitude (MEOS::Meos::TemporalInstant makes them in SRID 4326)
constexpr int32_t TEMPORAL_POINT_SRID = 4326;

/// The TGEOMPOINT instant of the TemporalPoint at point, none when MEOS makes none (its error is raised by the caller)
TInstant* instantOf(const int8_t* point)
{
    double lon = 0;
    double lat = 0;
    uint64_t ts = 0;
    std::memcpy(&lon, point, sizeof(lon));
    std::memcpy(&lat, point + sizeof(double), sizeof(lat));
    std::memcpy(&ts, point + (2 * sizeof(double)), sizeof(ts));
    GSERIALIZED* geometry = geompoint_make2d(TEMPORAL_POINT_SRID, lon, lat);
    TInstant* instant = geometry == nullptr ? nullptr : tpointinst_make(geometry, MeosRuntime::timestamptz(ts));
    std::free(geometry);
    return instant;
}

/// The TGEOMPOINT instant of a TemporalPoint
int8_t* tgeompointOfTemporalPoint(int8_t* a0, int8_t* out)
{
    MeosRuntime::initialized();
    static_cast<void>(out);
    if (MeosRuntime::lengthOf(a0) != TEMPORAL_POINT_SIZE)
    {
        return MeosRuntime::absent();
    }
    meos_errno_reset();
    TInstant* instant = instantOf(MeosRuntime::contentOf(a0));
    MeosRuntime::raised("tpointinst_make");
    if (instant == nullptr)
    {
        return MeosRuntime::absent();
    }
    return MeosRuntime::image(
        instant, static_cast<size_t>(temporal_mem_size(static_cast<const Temporal*>(static_cast<const void*>(instant)))));
}

/// The TGEOMPOINT of the points of a TemporalPointSequence, in the order the sequence holds them (TEMPORAL_SEQUENCE
/// sorts them by time): a linear sequence of points in SRID 4326, normalized as appendInstantAgg's is. An empty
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
    /// TEMPORAL_SEQUENCE answers its points in time order, keeping a point repeated at the same timestamp, as a source
    /// sending a reading twice repeats it; a MEOS sequence holds one instant per timestamp, so only the first is kept
    bool first = true;
    uint64_t previous = 0;
    for (size_t i = 0; i < count; ++i)
    {
        uint64_t ts = 0;
        std::memcpy(&ts, points + (i * TEMPORAL_POINT_SIZE) + (2 * sizeof(double)), sizeof(ts));
        if (not first and ts == previous)
        {
            continue;
        }
        first = false;
        previous = ts;
        TInstant* instant = instantOf(points + (i * TEMPORAL_POINT_SIZE));
        if (instant == nullptr)
        {
            release();
            MeosRuntime::raised("tpointinst_make");
            return MeosRuntime::absent();
        }
        instants.push_back(instant);
    }
    TSequence* sequence = tsequence_make(instants.data(), static_cast<int>(instants.size()), true, true, LINEAR, true);
    release();
    MeosRuntime::raised("tsequence_make");
    if (sequence == nullptr)
    {
        return MeosRuntime::absent();
    }
    return MeosRuntime::image(
        sequence, static_cast<size_t>(temporal_mem_size(static_cast<const Temporal*>(static_cast<const void*>(sequence)))));
}

/// The GEOMETRY of a Polygon {vertices: VECTOR<Point {x, y}>}: one ring through its vertices, in SRID 4326, built from
/// its WKB as Leo's wrapper builds a polygon (MEOS::Meos::StaticGeometry). A polygon of no vertex is no value.
int8_t* geometryOfPolygon(int8_t* a0, int8_t* out)
{
    MeosRuntime::initialized();
    static_cast<void>(out);
    constexpr size_t pointSize = 2 * sizeof(double);
    const size_t size = MeosRuntime::lengthOf(a0);
    const size_t count = size / pointSize;
    if (count == 0)
    {
        return MeosRuntime::absent();
    }
    /// Byte order (little endian), type 3 (polygon), one ring, its number of points, then the points
    constexpr size_t header = 1 + (3 * sizeof(uint32_t));
    std::vector<uint8_t> wkb(header + (count * pointSize));
    wkb[0] = 1;
    const uint32_t type = 3;
    const uint32_t rings = 1;
    const auto points = static_cast<uint32_t>(count);
    std::memcpy(wkb.data() + 1, &type, sizeof(type));
    std::memcpy(wkb.data() + 5, &rings, sizeof(rings));
    std::memcpy(wkb.data() + 9, &points, sizeof(points));
    std::memcpy(wkb.data() + header, MeosRuntime::contentOf(a0), count * pointSize);
    meos_errno_reset();
    GSERIALIZED* geometry = geo_from_ewkb(wkb.data(), wkb.size(), TEMPORAL_POINT_SRID);
    MeosRuntime::raised("geo_from_ewkb");
    if (geometry == nullptr)
    {
        return MeosRuntime::absent();
    }
    return MeosRuntime::image(geometry, static_cast<size_t>(geo_mem_size(geometry)));
}

/// The STBOX of a SpatioTemporalBox {xmin, xmax, ymin, ymax: FLOAT64, tsmin, tsmax: UINT64}: its space in SRID 4326 and
/// its closed time span, as Leo's wrapper builds one (MEOS::Meos::SpatioTemporalBox)
int8_t* stboxOfSpatioTemporalBox(int8_t* a0, int8_t* out)
{
    MeosRuntime::initialized();
    static_cast<void>(out);
    constexpr size_t boxSize = (4 * sizeof(double)) + (2 * sizeof(uint64_t));
    if (MeosRuntime::lengthOf(a0) != boxSize)
    {
        return MeosRuntime::absent();
    }
    std::array<double, 4> bounds{};
    std::array<uint64_t, 2> times{};
    const int8_t* box = MeosRuntime::contentOf(a0);
    std::memcpy(bounds.data(), box, sizeof(bounds));
    std::memcpy(times.data(), box + sizeof(bounds), sizeof(times));
    meos_errno_reset();
    Span* span = tstzspan_make(MeosRuntime::timestamptz(times[0]), MeosRuntime::timestamptz(times[1]), true, true);
    STBox* result = span == nullptr
        ? nullptr
        : stbox_make(true, false, false, TEMPORAL_POINT_SRID, bounds[0], bounds[1], bounds[2], bounds[3], 0.0, 0.0, span);
    std::free(span);
    MeosRuntime::raised("stbox_make");
    if (result == nullptr)
    {
        return MeosRuntime::absent();
    }
    return MeosRuntime::image(result, sizeof(STBox));
}

template <auto Kernel>
void addBridge(PluginDescriptor& descriptor, const char* key, const bool answersNone)
{
    descriptor.entries.push_back(EntryProvision{
        .registryClassName = "PhysicalFunctionRegistry",
        .key = key,
        .entry = std::any{PhysicalFunctionRegistry::EntryType{
            [answersNone](PhysicalFunctionRegistryArguments arguments) -> PhysicalFunction
            {
                return MeosPhysicalFunction(
                    MeosKernel{Kernel},
                    {DataType::Type::VARSIZED},
                    DataType::Type::VARSIZED,
                    answersNone,
                    std::move(arguments.childFunctions),
                    std::move(arguments.inputTypes),
                    std::move(arguments.outputType));
            }}}});
}

void describe(PluginDescriptor& descriptor)
{
    addBridge<&geometryOfPolygon>(descriptor, "MeosCustom_geometry_Polygon", true);
    addBridge<&stboxOfSpatioTemporalBox>(descriptor, "MeosCustom_stbox_SpatioTemporalBox", false);
    descriptor.entries.push_back(EntryProvision{
        .registryClassName = "PhysicalFunctionRegistry",
        .key = "MeosCustom_tgeompoint_TemporalPoint",
        .entry = std::any{PhysicalFunctionRegistry::EntryType{
            [](PhysicalFunctionRegistryArguments arguments) -> PhysicalFunction
            {
                return MeosPhysicalFunction(
                    MeosKernel{&tgeompointOfTemporalPoint},
                    {DataType::Type::VARSIZED},
                    DataType::Type::VARSIZED,
                    false,
                    std::move(arguments.childFunctions),
                    std::move(arguments.inputTypes),
                    std::move(arguments.outputType));
            }}}});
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
