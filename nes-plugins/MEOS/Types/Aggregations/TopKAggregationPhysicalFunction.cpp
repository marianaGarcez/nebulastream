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

#include <TopKAggregationPhysicalFunction.hpp>

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <utility>
#include <Aggregation/Function/AggregationPhysicalFunction.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/StructData.hpp>
#include <DataTypes/VectorData.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/Record.hpp>
#include <nautilus/function.hpp>
#include <AggregationPhysicalFunctionRegistry.hpp>
#include <ErrorHandling.hpp>
#include <ExecutionContext.hpp>
#include <TopKAggregationLogicalFunction.hpp>
#include <val.hpp>
#include <val_ptr.hpp>

namespace NES
{
namespace
{
/// The state: the number of candidates, then the candidates, nearest first
constexpr size_t CandidatesAt = sizeof(uint64_t);

uint64_t countOf(const int8_t* state)
{
    uint64_t count = 0;
    std::memcpy(&count, state, sizeof(count));
    return count;
}

/// Whether candidate a ranks before b: the smaller distance, a distance that is no number last, then the smaller ids in
/// the order of their fields, so that the k kept do not depend on the order the rows arrive in
bool ranksBefore(const int8_t* a, const int8_t* b, const uint64_t size)
{
    double da = 0;
    double db = 0;
    std::memcpy(&da, a, sizeof(double));
    std::memcpy(&db, b, sizeof(double));
    const bool naA = std::isnan(da);
    const bool naB = std::isnan(db);
    if (naA != naB)
    {
        return naB;
    }
    if (not naA and da != db)
    {
        return da < db;
    }
    for (uint64_t at = sizeof(double); at + sizeof(uint64_t) <= size; at += sizeof(uint64_t))
    {
        uint64_t ia = 0;
        uint64_t ib = 0;
        std::memcpy(&ia, a + at, sizeof(ia));
        std::memcpy(&ib, b + at, sizeof(ib));
        if (ia != ib)
        {
            return ia < ib;
        }
    }
    return false;
}

/// The candidate inserted where it ranks among the k the state may hold
void insert(int8_t* state, const int8_t* candidate, const uint64_t size, const uint64_t k)
{
    const uint64_t count = countOf(state);
    int8_t* candidates = state + CandidatesAt;
    uint64_t at = count;
    while (at > 0 and ranksBefore(candidate, candidates + ((at - 1) * size), size))
    {
        --at;
    }
    if (at >= k)
    {
        return;
    }
    const uint64_t kept = count < k ? count + 1 : k;
    /// The candidates after it move one place on, the last falling off once k are held
    std::memmove(candidates + ((at + 1) * size), candidates + (at * size), (kept - 1 - at) * size);
    std::memcpy(candidates + (at * size), candidate, size);
    std::memcpy(state, &kept, sizeof(kept));
}

void combineStates(int8_t* into, const int8_t* from, const uint64_t size, const uint64_t k)
{
    const uint64_t count = countOf(from);
    for (uint64_t i = 0; i < count; ++i)
    {
        insert(into, from + CandidatesAt + (i * size), size, k);
    }
}

void clear(int8_t* state)
{
    constexpr uint64_t none = 0;
    std::memcpy(state, &none, sizeof(none));
}

/// The candidates of the state copied out, where the answer keeps them
void copyCandidates(int8_t* destination, const int8_t* state, const uint64_t size)
{
    std::memcpy(destination, state + CandidatesAt, countOf(state) * size);
}
}

TopKAggregationPhysicalFunction::TopKAggregationPhysicalFunction(
    DataType inputType, DataType resultType, PhysicalFunction inputFunction, Record::RecordFieldIdentifier resultFieldIdentifier, const uint64_t k)
    : AggregationPhysicalFunction(std::move(inputType), std::move(resultType), std::move(inputFunction), std::move(resultFieldIdentifier))
    , k(k)
    , candidateSize(this->inputType.getSizeInBytesWithoutNull())
{
}

void TopKAggregationPhysicalFunction::lift(
    const nautilus::val<AggregationState*>& aggregationState, BorrowedNautilusBuffer, PipelineMemoryProvider& pipelineMemoryProvider, const Record& record)
{
    const auto candidate = inputFunction.execute(record, pipelineMemoryProvider.arena).getRawValueAs<StructData>();
    nautilus::invoke(
        insert,
        static_cast<nautilus::val<int8_t*>>(aggregationState),
        candidate.getRawPtr(),
        nautilus::val<uint64_t>(candidateSize),
        nautilus::val<uint64_t>(k));
}

void TopKAggregationPhysicalFunction::combine(
    nautilus::val<AggregationState*> aggregationState1,
    BorrowedNautilusBuffer,
    nautilus::val<AggregationState*> aggregationState2,
    BorrowedNautilusBuffer,
    PipelineMemoryProvider&)
{
    nautilus::invoke(
        combineStates,
        static_cast<nautilus::val<int8_t*>>(aggregationState1),
        static_cast<nautilus::val<int8_t*>>(aggregationState2),
        nautilus::val<uint64_t>(candidateSize),
        nautilus::val<uint64_t>(k));
}

Record TopKAggregationPhysicalFunction::lower(
    nautilus::val<AggregationState*> aggregationState, BorrowedNautilusBuffer, PipelineMemoryProvider& pipelineMemoryProvider)
{
    const auto state = static_cast<nautilus::val<int8_t*>>(aggregationState);
    const auto count = nautilus::invoke(countOf, state);
    const nautilus::val<uint64_t> size = count * nautilus::val<uint64_t>(candidateSize);
    const nautilus::val<int8_t*> candidates = pipelineMemoryProvider.arena.allocateMemory(size);
    nautilus::invoke(copyCandidates, candidates, state, nautilus::val<uint64_t>(candidateSize));

    /// The answer is the STRUCT of one VECTOR field, laid out as TEMPORAL_SEQUENCE lays its TemporalPointSequence
    const VectorData list{candidates, inputType, size};
    const nautilus::val<int8_t*> structBuffer = pipelineMemoryProvider.arena.allocateMemory(resultType.getSizeInBytesWithoutNull());
    VarVal{list, false, false}.writeToMemory(structBuffer);
    const StructData answer{structBuffer, resultType.fields};

    Record resultRecord;
    resultRecord.write(resultFieldIdentifier, VarVal{answer, false, false});
    return resultRecord;
}

void TopKAggregationPhysicalFunction::reset(nautilus::val<AggregationState*> aggregationState, BorrowedNautilusBuffer, PipelineMemoryProvider&)
{
    nautilus::invoke(clear, static_cast<nautilus::val<int8_t*>>(aggregationState));
}

void TopKAggregationPhysicalFunction::cleanup(nautilus::val<AggregationState*>)
{
    /// No-op: the state holds no buffer and nothing allocated
}

size_t TopKAggregationPhysicalFunction::getSizeOfStateInBytes() const
{
    return CandidatesAt + (k * candidateSize);
}

AggregationPhysicalFunctionRegistryReturnType TopKAggregationPhysicalFunction::create(AggregationPhysicalFunctionRegistryArguments arguments)
{
    PRECONDITION(arguments.logicalFunction.has_value(), "TOP_K reads its k from its logical function");
    const auto logical = arguments.logicalFunction->tryGetAs<TopKAggregationLogicalFunction>();
    PRECONDITION(logical.has_value(), "TOP_K is lowered from a TOP_K logical function");
    return std::make_shared<TopKAggregationPhysicalFunction>(
        std::move(arguments.inputType),
        std::move(arguments.resultType),
        arguments.inputFunction,
        arguments.resultFieldIdentifier,
        logical->get().getK());
}
}
