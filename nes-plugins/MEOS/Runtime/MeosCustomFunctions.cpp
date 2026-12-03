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

/// The MEOS functions written by hand, over types the MEOS catalog does not know: the bridge from Leo's native types to
/// a MEOS TGEOMPOINT, as more signatures of the generated tgeompoint, so that every MEOS function takes them: a
/// TemporalPoint {lon, lat, ts} as an instant, eDwithin(tgeompoint(TemporalPoint(lon, lat, ts)), ...), and a trajectory,
/// TemporalPointSequence {sequence: VECTOR<TemporalPoint>} (the TEMPORAL_SEQUENCE aggregate answers one), as a sequence,
/// speed(tgeompoint(TEMPORAL_SEQUENCE(TemporalPoint(lon, lat, ts)))). The points are longitude and latitude, SRID 4326,
/// as Leo's MEOS wrapper makes them (MEOS::Meos::TemporalInstant). Leo's Polygon {vertices: VECTOR<Point>} and
/// SpatioTemporalBox {xmin, xmax, ymin, ymax, tsmin, tsmax} are bridged the same way, to a MEOS GEOMETRY and STBOX:
/// eDwithin(tgeompoint(TemporalPoint(...)), geometry(polygon), d), nearestApproachDistance(..., stbox(box)). Their kernels are in
/// Runtime/MeosCustomFunctionKernels.cpp.

#include <array>
#include <span>
#include <string_view>
#include <Functions/MeosLogicalFunction.hpp>

namespace NES
{

namespace
{
constexpr std::array<std::string_view, 1> pointArguments{"TemporalPoint"};
constexpr std::array<std::string_view, 1> sequenceArguments{"TemporalPointSequence"};

constexpr std::array<std::string_view, 1> polygonArguments{"Polygon"};
constexpr std::array<std::string_view, 1> boxArguments{"SpatioTemporalBox"};

constexpr std::array geometryOverloads{MeosOverload{polygonArguments, "GEOMETRY", "MeosCustom_geometry_Polygon", true}};
constexpr std::array stboxOverloads{MeosOverload{boxArguments, "STBOX", "MeosCustom_stbox_SpatioTemporalBox", false}};

constexpr std::array tgeompointOverloads{
    MeosOverload{pointArguments, "TGEOMPOINT", "MeosCustom_tgeompoint_TemporalPoint", false},
    MeosOverload{sequenceArguments, "TGEOMPOINT", "MeosCustom_tgeompoint_TemporalPointSequence", true}};
}

std::span<const MeosFunction> meosCustomFunctions()
{
    /// In the order of their SQL names, as the generated table is
    static constexpr std::array functions{
        MeosFunction{"geometry", geometryOverloads},
        MeosFunction{"stbox", stboxOverloads},
        MeosFunction{"tgeompoint", tgeompointOverloads}};
    return functions;
}

}
