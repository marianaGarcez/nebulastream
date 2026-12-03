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

/// The MEOS functions written by hand, over types the MEOS catalog does not know: the bridge from Leo's native
/// trajectory, TemporalPointSequence {sequence: VECTOR<TemporalPoint>} (the TEMPORAL_SEQUENCE aggregate answers one), to
/// a MEOS TGEOMPOINT, as one more signature of the generated tgeompoint, so that every MEOS function takes it:
/// speed(tgeompoint(TEMPORAL_SEQUENCE(TemporalPoint(lon, lat, ts)))). Their kernels are in
/// Runtime/MeosCustomFunctionKernels.cpp.

#include <array>
#include <span>
#include <string_view>
#include <Functions/MeosLogicalFunction.hpp>

namespace NES
{

namespace
{
constexpr std::array<std::string_view, 1> sequenceArguments{"TemporalPointSequence"};

constexpr std::array tgeompointOverloads{
    MeosOverload{sequenceArguments, "TGEOMPOINT", "MeosCustom_tgeompoint_TemporalPointSequence", true}};
}

std::span<const MeosFunction> meosCustomFunctions()
{
    static constexpr std::array functions{MeosFunction{"tgeompoint", tgeompointOverloads}};
    return functions;
}

}
