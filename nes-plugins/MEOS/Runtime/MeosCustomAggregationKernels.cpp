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

/// The operations of the aggregates of Runtime/MeosCustomAggregations.cpp, run by the MeosAggregate template as the
/// generated ones are. Both gather every row of the window and compute in Final.

#include <algorithm>
#include <any>
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <numbers>
#include <utility>
#include <vector>

extern "C" {
#include <meos.h>
#include <meos_geo.h>
}

#include <Aggregations/MeosAggregationPhysicalFunction.hpp>
#include <DataTypes/DataType.hpp>
#include <Plugins/BuiltinPlugins.hpp>
#include <Plugins/PluginDescriptor.hpp>
#include <AggregationPhysicalFunctionRegistry.hpp>
#include <ErrorHandling.hpp>
#include <MeosAggregateRuntime.hpp>
#include <MeosKernelRuntime.hpp>

namespace NES
{

namespace
{

int8_t* writeTemporal(void* value)
{
    if (value == nullptr)
    {
        return MeosRuntime::absent();
    }
    const auto size = static_cast<size_t>(temporal_mem_size(static_cast<const Temporal*>(value)));
    return MeosRuntime::image(value, size);
}

int64_t startOf(const void* value)
{
    return temporal_start_timestamptz(static_cast<const Temporal*>(value));
}

void requireInstant(const void* value, const char* aggregate)
{
    if (temporal_num_instants(static_cast<const Temporal*>(value)) != 1)
    {
        throw ArithmeticalError("{} takes one instant per row", aggregate);
    }
}

double startX(const Temporal* point)
{
    auto* x = tpoint_get_x(point);
    MeosRuntime::raised("tpoint_get_x");
    const double value = tfloat_start_value(x);
    std::free(x);
    return value;
}

double startY(const Temporal* point)
{
    auto* y = tpoint_get_y(point);
    MeosRuntime::raised("tpoint_get_y");
    const double value = tfloat_start_value(y);
    std::free(y);
    return value;
}

/// ---- stayLocationsAgg(point, radiusKm, minutes [, noDataMinutes]) ----
/// scikit-mobility's detection.stay_locations (version 1.3.1), as MAT-Builder calls it: min_speed_kmh unset. A stay
/// is anchored at its first point and ends at the first point farther than the radius from it, or at the last point.
/// Its time is measured up to that point. The answer is a TGEOMPOINT sequence set, each sequence staying at the
/// median of the stay's points over [start, leaving). The points are longitude and latitude (SRID 4326, or none).
struct StayPoint
{
    double lng;
    double lat;
    TimestampTz t;
};

struct StayState
{
    std::vector<StayPoint> points;
    double radiusKm;
    double minutes;
    double noDataMinutes;
    int32_t srid;
};

/// gislib.getDistanceByHaversine, operation by operation, so that a distance at the radius compares the same
double haversineKm(const double latA, const double lngA, const double latB, const double lngB)
{
    constexpr double Pi = std::numbers::pi;
    const double lon1 = lngA * Pi / 180.0;
    const double lon2 = lngB * Pi / 180.0;
    const double lat1 = latA * Pi / 180.0;
    const double lat2 = latB * Pi / 180.0;
    const double sinLat = std::sin((lat2 - lat1) / 2);
    const double sinLng = std::sin((lon2 - lon1) / 2.0);
    const double a = (sinLat * sinLat) + (std::cos(lat1) * std::cos(lat2) * (sinLng * sinLng));
    return 6371.0 * (2.0 * std::atan2(std::sqrt(a), std::sqrt(1.0 - a)));
}

double minutesBetween(const TimestampTz from, const TimestampTz to)
{
    return static_cast<double>(to - from) / 1e6 / 60.0;
}

double median(std::vector<double> values)
{
    std::ranges::sort(values);
    const auto n = values.size();
    return n % 2 == 1 ? values[n / 2] : (values[(n / 2) - 1] + values[n / 2]) / 2.0;
}

TSequence* staySequence(const StayState& state, const double lng, const double lat, const TimestampTz from, const TimestampTz to)
{
    auto* point = geompoint_make2d(state.srid, lng, lat);
    std::array<TInstant*, 2> instants{tpointinst_make(point, from), tpointinst_make(point, to)};
    auto* sequence = tsequence_make(instants.data(), 2, true, false, LINEAR, false);
    std::free(instants[0]);
    std::free(instants[1]);
    std::free(point);
    MeosRuntime::raised("tsequence_make");
    return sequence;
}

void* stayLocations(const StayState& state)
{
    const auto& points = state.points;
    std::vector<TSequence*> stays;
    std::vector<double> lats{points[0].lat};
    std::vector<double> lngs{points[0].lng};
    StayPoint anchor = points[0];
    const size_t steps = points.size() - 1;
    for (size_t i = 0; i < steps; ++i)
    {
        const auto& point = points[i + 1];
        if (minutesBetween(points[i].t, point.t) > state.noDataMinutes)
        {
            anchor = point;
            lats.clear();
            lngs.clear();
        }
        const double elapsed = minutesBetween(anchor.t, point.t);
        const bool left = haversineKm(anchor.lat, anchor.lng, point.lat, point.lng) > state.radiusKm;
        if (left or i == steps - 1)
        {
            if (elapsed > state.minutes and not lats.empty())
            {
                stays.push_back(staySequence(state, median(lngs), median(lats), anchor.t, point.t));
            }
            anchor = point;
            lats.clear();
            lngs.clear();
        }
        lats.push_back(point.lat);
        lngs.push_back(point.lng);
    }
    if (stays.empty())
    {
        return nullptr;
    }
    auto* result = tsequenceset_make(stays.data(), static_cast<int>(stays.size()), false);
    for (auto* stay : stays)
    {
        std::free(stay);
    }
    MeosRuntime::raised("tsequenceset_make");
    return result;
}

template <bool WithGap>
struct StayLocationsOps
{
    struct Row
    {
        void* a0;
        double radiusKm;
        double minutes;
        double noDataMinutes;
    };

    static constexpr bool GATHERS = true;
    static constexpr bool HAS_FINAL = true;
    static constexpr bool KEEPS = true;

    static bool Read(Row& row, int8_t* a0, int8_t* block)
    {
        row.a0 = MeosRuntime::laid(a0);
        if (row.a0 == nullptr)
        {
            return false;
        }
        row.radiusKm = MeosRuntime::number<double>(MeosRuntime::literal(block, 0));
        row.minutes = MeosRuntime::number<double>(MeosRuntime::literal(block, 1));
        row.noDataMinutes = std::numeric_limits<double>::infinity();
        if constexpr (WithGap)
        {
            row.noDataMinutes = MeosRuntime::number<double>(MeosRuntime::literal(block, 2));
        }
        return true;
    }

    static void* Transition(void* s, Row& row)
    {
        requireInstant(row.a0, "stayLocationsAgg");
        const auto* point = static_cast<const Temporal*>(row.a0);
        const auto srid = tspatial_srid(point);
        if (srid != 0 and srid != 4326)
        {
            throw ArithmeticalError("stayLocationsAgg takes longitude and latitude (SRID 4326), but got SRID {}", srid);
        }
        if (not(row.radiusKm >= 0) or not(row.minutes >= 0))
        {
            throw ArithmeticalError("stayLocationsAgg takes a radius and a duration of at least 0");
        }
        auto* state = static_cast<StayState*>(s);
        if (state == nullptr)
        {
            state = new StayState{
                .points = {}, .radiusKm = row.radiusKm, .minutes = row.minutes, .noDataMinutes = row.noDataMinutes, .srid = srid};
        }
        state->points.push_back(StayPoint{.lng = startX(point), .lat = startY(point), .t = startOf(point)});
        return state;
    }

    static void Free(Row& row) { std::free(row.a0); }

    static void* Final(void* s) { return stayLocations(*static_cast<StayState*>(s)); }

    static void Release(void* s) { delete static_cast<StayState*>(s); }

    static int8_t* Write(void* v, int8_t*) { return writeTemporal(v); }

    static int64_t Order(const Row& row) { return startOf(row.a0); }
};

/// ---- clusterDBSCANAgg(stop, tolerance, minPoints) ----
/// MEOS's geo_cluster_dbscan over the stops of a window, each a TGEOMPOINT instant: the stop's center at its start,
/// which identifies it. The answer is a discrete TINT, the cluster of each stop at its start, -1 for a noise point.
/// The tolerance is in the units of the points' coordinates.
struct ClusterState
{
    std::vector<GSERIALIZED*> points;
    std::vector<TimestampTz> times;
    double tolerance;
    int32_t minPoints;

    ClusterState(const double tolerance, const int32_t minPoints) : tolerance(tolerance), minPoints(minPoints) { }

    ClusterState(const ClusterState&) = delete;
    ClusterState& operator=(const ClusterState&) = delete;

    ~ClusterState()
    {
        for (auto* point : points)
        {
            std::free(point);
        }
    }
};

struct ClusterDBSCANOps
{
    struct Row
    {
        void* a0;
        double tolerance;
        int32_t minPoints;
    };

    static constexpr bool GATHERS = true;
    static constexpr bool HAS_FINAL = true;
    static constexpr bool KEEPS = true;

    static bool Read(Row& row, int8_t* a0, int8_t* block)
    {
        row.a0 = MeosRuntime::laid(a0);
        if (row.a0 == nullptr)
        {
            return false;
        }
        row.tolerance = MeosRuntime::number<double>(MeosRuntime::literal(block, 0));
        row.minPoints = static_cast<int32_t>(MeosRuntime::number<int64_t>(MeosRuntime::literal(block, 1)));
        return true;
    }

    static void* Transition(void* s, Row& row)
    {
        requireInstant(row.a0, "clusterDBSCANAgg");
        auto* state = static_cast<ClusterState*>(s);
        if (state == nullptr)
        {
            state = new ClusterState{row.tolerance, row.minPoints};
        }
        const auto t = startOf(row.a0);
        if (not state->times.empty() and state->times.back() == t)
        {
            delete state;
            throw ArithmeticalError("clusterDBSCANAgg identifies a stop by its start, but two stops start at the same time");
        }
        state->times.push_back(t);
        state->points.push_back(tgeo_start_value(static_cast<const Temporal*>(row.a0)));
        return state;
    }

    static void Free(Row& row) { std::free(row.a0); }

    static void* Final(void* s)
    {
        auto& state = *static_cast<ClusterState*>(s);
        int count = 0;
        meos_errno_reset();
        auto* clusters = geo_cluster_dbscan(
            const_cast<const GSERIALIZED**>(state.points.data()),
            static_cast<uint32_t>(state.points.size()),
            state.tolerance,
            state.minPoints,
            &count);
        MeosRuntime::raised("geo_cluster_dbscan");
        std::vector<TInstant*> instants;
        instants.reserve(static_cast<size_t>(count));
        for (int i = 0; i < count; ++i)
        {
            /// A noise point, UINT32_MAX, is -1
            instants.push_back(tintinst_make(static_cast<int32_t>(clusters[i]), state.times[static_cast<size_t>(i)]));
        }
        std::free(clusters);
        auto* result = tsequence_make(instants.data(), count, true, true, DISCRETE, false);
        for (auto* instant : instants)
        {
            std::free(instant);
        }
        MeosRuntime::raised("tsequence_make");
        return result;
    }

    static void Release(void* s) { delete static_cast<ClusterState*>(s); }

    static int8_t* Write(void* v, int8_t*) { return writeTemporal(v); }

    static int64_t Order(const Row& row) { return startOf(row.a0); }
};

template <typename Ops>
constexpr MeosAggregateKernels kernelsOf{
    &MeosRuntime::MeosAggregate<Ops>::Initialize,
    &MeosRuntime::MeosAggregate<Ops>::Update,
    &MeosRuntime::MeosAggregate<Ops>::Combine,
    &MeosRuntime::MeosAggregate<Ops>::Finish,
    MeosRuntime::MeosAggregate<Ops>::StateSize};

constexpr std::array stayLiterals{DataType::Type::FLOAT64, DataType::Type::FLOAT64};
constexpr std::array stayGapLiterals{DataType::Type::FLOAT64, DataType::Type::FLOAT64, DataType::Type::FLOAT64};
constexpr std::array clusterLiterals{DataType::Type::FLOAT64, DataType::Type::INT32};

template <typename Ops, const auto& Literals>
void add(PluginDescriptor& descriptor, const char* key)
{
    descriptor.entries.push_back(EntryProvision{
        .registryClassName = "AggregationPhysicalFunctionRegistry",
        .key = key,
        .entry = std::any{AggregationPhysicalFunctionRegistry::EntryType{
            [](AggregationPhysicalFunctionRegistryArguments arguments) -> AggregationPhysicalFunctionRegistryReturnType
            { return meosAggregation(std::move(arguments), DataType::Type::VARSIZED, Literals, kernelsOf<Ops>); }}}});
}

void describe(PluginDescriptor& descriptor)
{
    add<StayLocationsOps<false>, stayLiterals>(descriptor, "MeosAggregate_stayLocationsAgg_0");
    add<StayLocationsOps<true>, stayGapLiterals>(descriptor, "MeosAggregate_stayLocationsAgg_1");
    add<ClusterDBSCANOps, clusterLiterals>(descriptor, "MeosAggregate_clusterDBSCANAgg_0");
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
