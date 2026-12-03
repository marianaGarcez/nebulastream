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

#include <Aggregations/MeosAggregationPhysicalFunction.hpp>

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <span>
#include <string>
#include <utility>
#include <vector>
#include <Aggregation/Function/AggregationPhysicalFunction.hpp>
#include <Aggregations/MeosAggregationLogicalFunction.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/StructData.hpp>
#include <DataTypes/VarVal.hpp>
#include <DataTypes/VariableSizedData.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/Record.hpp>
#include <Util/Strings.hpp>
#include <Arena.hpp>
#include <ErrorHandling.hpp>
#include <ExecutionContext.hpp>
#include <MeosAggregateRuntime.hpp>
#include <MeosRegistration.hpp>
#include <MeosKernelRuntime.hpp>
#include <function.hpp>
#include <val.hpp>

namespace NES
{

namespace
{
/// The argument naming a variable-sized value, written in its slot, as a MeosPhysicalFunction writes it
void nameArgument(int8_t* slot, const uint64_t size, const int8_t* content)
{
    const MeosRuntime::Argument argument{.size = size, .content = content};
    std::memcpy(slot, &argument, sizeof(argument));
}

/// The length of the value a kernel answers, 0 for none
uint64_t answeredLength(const int8_t* answer)
{
    uint32_t length = 0;
    if (answer != nullptr)
    {
        std::memcpy(&length, answer, sizeof(length));
    }
    return length;
}

/// The bytes of the value a kernel answers copied where they are kept, and the answer freed
void keepAnswer(int8_t* destination, int8_t* answer, const uint64_t length)
{
    if (answer != nullptr)
    {
        std::memcpy(destination, answer + sizeof(uint32_t), length);
        std::free(answer);
    }
}

/// Whether the aggregate answered no value, as its Finish flags it
bool answeredNull(const int8_t* out)
{
    return out[MeosRuntime::AnswerNullAt] != 0;
}

/// The value at the end of the block
template <typename T>
void append(std::vector<int8_t>& block, const T value)
{
    const auto at = block.size();
    block.resize(at + sizeof(T));
    std::memcpy(block.data() + at, &value, sizeof(T));
}

/// The text of a constant, without the quotes of a string
std::string constantText(const ConstantValueLogicalFunction& constant)
{
    auto text = constant.getConstantValue();
    if (text.size() >= 2 and text.front() == '\'' and text.back() == '\'')
    {
        text = text.substr(1, text.size() - 2);
    }
    return text;
}

/// The block of the constants: the offset of each, then each in the form a MEOS kernel takes an argument of its
/// type, a variable-sized one as the Argument naming its bytes, a number in a slot of 8 bytes. A typed constant
/// of a MEOS type (TBOX('...')) holds the memory image its type reads from the text, an untyped one its text.
/// The logical aggregation chose the overload whose literal types the constants read as.
std::shared_ptr<MeosAggregationPhysicalFunction::LiteralBlock>
literalBlock(const std::span<const DataType::Type> types, const std::vector<LogicalFunction>& literals)
{
    PRECONDITION(types.size() == literals.size(), "an overload of a MEOS aggregate takes one constant per literal type it states");
    auto result = std::make_shared<MeosAggregationPhysicalFunction::LiteralBlock>();
    std::vector<std::string> texts;
    for (size_t i = 0; i < literals.size(); ++i)
    {
        const auto constant = literals[i].tryGetAs<ConstantValueLogicalFunction>();
        PRECONDITION(constant.has_value(), "a constant of a MEOS aggregate is a constant value");
        const auto text = constantText(constant->get());
        texts.push_back(text);
        std::vector<int8_t> value;
        if (types[i] == DataType::Type::VARSIZED)
        {
            /// A constant is passed as its text. MobilityNebula also reads typed MEOS constants (TBOX('...')) into their
            /// bytes here; this branch cannot express a typed STRUCT constant yet (open question for Leo), so a MEOS-typed
            /// literal of an aggregate is not supported until it can.
            value.assign(text.begin(), text.end());
        }
        result->values.push_back(std::move(value));
    }
    /// The values do not move once the block names them
    auto& block = result->block;
    block.resize(literals.size() * sizeof(uint32_t));
    for (size_t i = 0; i < literals.size(); ++i)
    {
        const auto offset = static_cast<uint32_t>(block.size());
        std::memcpy(block.data() + (i * sizeof(uint32_t)), &offset, sizeof(offset));
        const auto& text = texts[i];
        switch (types[i])
        {
            case DataType::Type::VARSIZED:
                append(block, MeosRuntime::Argument{.size = result->values[i].size(), .content = result->values[i].data()});
                break;
            case DataType::Type::BOOLEAN:
                append(block, static_cast<int64_t>(toUpperCase(text) == "TRUE"));
                break;
            case DataType::Type::FLOAT64:
                append(block, std::stod(text));
                break;
            case DataType::Type::UINT64:
                append(block, static_cast<uint64_t>(std::stoull(text)));
                break;
            default:
                append(block, static_cast<int64_t>(std::stoll(text)));
                break;
        }
    }
    return result;
}
}

MeosAggregationPhysicalFunction::MeosAggregationPhysicalFunction(
    DataType inputType,
    DataType resultType,
    PhysicalFunction inputFunction,
    Record::RecordFieldIdentifier resultFieldIdentifier,
    const DataType::Type argumentType,
    const std::span<const DataType::Type> literalTypes,
    const std::vector<LogicalFunction>& literals,
    const MeosAggregateKernels& kernels)
    : AggregationPhysicalFunction(std::move(inputType), std::move(resultType), std::move(inputFunction), std::move(resultFieldIdentifier))
    , argumentType(argumentType)
    , literals(literalBlock(literalTypes, literals))
    , kernels(kernels)
{
}

void MeosAggregationPhysicalFunction::lift(
    const nautilus::val<AggregationState*>& aggregationState,
    BorrowedNautilusBuffer parentBuffer,
    PipelineMemoryProvider& pipelineMemoryProvider,
    const Record& record)
{
    const auto slot = static_cast<nautilus::val<int8_t*>>(aggregationState);
    const auto value = inputFunction.execute(record, pipelineMemoryProvider.arena);
    const auto update = [&]
    {
        auto argument = pipelineMemoryProvider.arena.allocateMemory(nautilus::val<size_t>(sizeof(MeosRuntime::Argument)));
        if (argumentType == DataType::Type::VARSIZED)
        {
            /// A MEOS type is its STRUCT {meos: VARSIZED}: the kernel takes the bytes of its one field
            const auto data = isMeosStructType(inputType) ? value.getRawValueAs<StructData>().at(size_t{0}).getRawValueAs<VariableSizedData>()
                                                          : value.getRawValueAs<VariableSizedData>();
            nautilus::invoke(nameArgument, argument, data.getSize(), data.getContent());
        }
        else
        {
            value.castToType(argumentType).writeToMemory(argument);
        }
        nautilus::invoke(
            kernels.update,
            slot,
            parentBuffer.asArg(),
            pipelineMemoryProvider.bufferProvider,
            argument,
            nautilus::val<bool>(argumentType == DataType::Type::VARSIZED));
    };
    if (value.isNullable())
    {
        /// The aggregate is STRICT: a null value is skipped
        if (not value.isNull())
        {
            update();
        }
        return;
    }
    update();
}

void MeosAggregationPhysicalFunction::combine(
    const nautilus::val<AggregationState*> aggregationState1,
    BorrowedNautilusBuffer parentBuffer1,
    const nautilus::val<AggregationState*> aggregationState2,
    BorrowedNautilusBuffer parentBuffer2,
    PipelineMemoryProvider& pipelineMemoryProvider)
{
    nautilus::invoke(
        kernels.combine,
        static_cast<nautilus::val<int8_t*>>(aggregationState1),
        parentBuffer1.asArg(),
        static_cast<nautilus::val<int8_t*>>(aggregationState2),
        parentBuffer2.asArg(),
        pipelineMemoryProvider.bufferProvider);
}

Record MeosAggregationPhysicalFunction::lower(
    const nautilus::val<AggregationState*> aggregationState,
    BorrowedNautilusBuffer parentBuffer,
    PipelineMemoryProvider& pipelineMemoryProvider)
{
    const auto out = pipelineMemoryProvider.arena.allocateMemory(nautilus::val<size_t>(MeosRuntime::AnswerSize));
    const auto answer = nautilus::invoke(
        kernels.finish,
        static_cast<nautilus::val<int8_t*>>(aggregationState),
        parentBuffer.asArg(),
        nautilus::val<int8_t*>(literals->block.data()),
        nautilus::val<bool>(argumentType == DataType::Type::VARSIZED),
        out);
    const auto null = nautilus::invoke(answeredNull, out);
    Record record;
    if (resultType.type != DataType::Type::VARSIZED and not isMeosStructType(resultType))
    {
        record.write(
            resultFieldIdentifier, VarVal::readVarValFromMemory(out, DataType{resultType.type, DataType::NULLABLE::IS_NULLABLE}, null));
        return record;
    }
    const auto length = nautilus::invoke(answeredLength, answer);
    auto result = pipelineMemoryProvider.arena.allocateVariableSizedData(length);
    nautilus::invoke(keepAnswer, result.getContent(), answer, length);
    if (not isMeosStructType(resultType))
    {
        record.write(resultFieldIdentifier, VarVal{result, true, null});
        return record;
    }
    /// A MEOS answer is wrapped into the STRUCT of its type, laid out as ConstructStructPhysicalFunction lays one
    const nautilus::val<int8_t*> cell
        = pipelineMemoryProvider.arena.allocateMemory(nautilus::val<size_t>(resultType.getSizeInBytesWithoutNull()));
    const StructData wrapped{cell, resultType.fields};
    wrapped.writeAt(size_t{0}, VarVal{result, false, nautilus::val<bool>(false)});
    record.write(resultFieldIdentifier, VarVal{wrapped, true, null});
    return record;
}

void MeosAggregationPhysicalFunction::reset(
    const nautilus::val<AggregationState*> aggregationState, BorrowedNautilusBuffer, PipelineMemoryProvider&)
{
    nautilus::invoke(kernels.initialize, static_cast<nautilus::val<int8_t*>>(aggregationState));
}

void MeosAggregationPhysicalFunction::cleanup(const nautilus::val<AggregationState*>)
{
    /// No-op: the state lives in children of the hash map's buffer, released with it
}

size_t MeosAggregationPhysicalFunction::getSizeOfStateInBytes() const
{
    return kernels.stateSize;
}

std::shared_ptr<AggregationPhysicalFunction> meosAggregation(
    AggregationPhysicalFunctionRegistryArguments arguments,
    const DataType::Type argumentType,
    const std::span<const DataType::Type> literalTypes,
    const MeosAggregateKernels& kernels)
{
    std::vector<LogicalFunction> literals;
    if (arguments.logicalFunction)
    {
        if (const auto logical = arguments.logicalFunction->tryGetAs<MeosAggregationLogicalFunction>())
        {
            literals = logical->get().getLiterals();
        }
    }
    return std::make_shared<MeosAggregationPhysicalFunction>(
        std::move(arguments.inputType),
        std::move(arguments.resultType),
        std::move(arguments.inputFunction),
        std::move(arguments.resultFieldIdentifier),
        argumentType,
        literalTypes,
        literals,
        kernels);
}

}
