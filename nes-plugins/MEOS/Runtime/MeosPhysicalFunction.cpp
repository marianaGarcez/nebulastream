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

#include <Functions/MeosPhysicalFunction.hpp>

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <optional>
#include <utility>
#include <variant>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <DataTypes/StructData.hpp>
#include <DataTypes/VectorData.hpp>
#include <DataTypes/VarVal.hpp>
#include <DataTypes/VariableSizedData.hpp>
#include <Functions/ConstantValuePhysicalFunction.hpp>
#include <Functions/ConstantValueVariableSizePhysicalFunction.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/Record.hpp>
#include <Arena.hpp>
#include <ErrorHandling.hpp>
#include <ExecutionContext.hpp>
#include <MeosKernelRuntime.hpp>
#include <MeosRegistration.hpp>
#include <function.hpp>
#include <val.hpp>

namespace NES
{

namespace
{
/// The number of arguments a kernel takes, its last parameter being the slot it answers a number in
template <typename Kernel>
struct KernelArity;

template <typename Result, typename... Parameters>
struct KernelArity<Result (*)(Parameters...)>
{
    static constexpr size_t value = sizeof...(Parameters) - 1;
};

/// The kernel of the given address called on the argument pointers unless an argument is null, when it
/// answers no value. Tested here rather than in the traced code, a null argument adds no branch to the
/// trace, so the trace of an expression grows with the number of its MEOS calls and not as a power of it.
template <typename Indices>
struct GuardedKernel;

template <size_t... Index>
struct GuardedKernel<std::index_sequence<Index...>>
{
    static int8_t* call(const bool null, const uint64_t kernel, MeosKernelArgument<Index>... arguments, int8_t* out)
    {
        if (null)
        {
            return nullptr;
        }
        return std::bit_cast<MeosKernelOfArity<sizeof...(Index)>>(kernel)(arguments..., out);
    }
};

/// The kernel called on the argument pointers, all of them, in order, unless an argument is null. The kernel
/// raises the error MEOS reports (MeosRuntime::raised), so the call may unwind.
template <typename Kernel, size_t... Index>
nautilus::val<int8_t*> callKernel(
    Kernel kernel,
    const nautilus::val<bool>& null,
    const std::vector<nautilus::val<int8_t*>>& pointers,
    const nautilus::val<int8_t*>& out,
    std::index_sequence<Index...> indices)
{
    return nautilus::invoke(
        {.modRefInfo = nautilus::ModRefInfo::ModRef, .noUnwind = false},
        &GuardedKernel<decltype(indices)>::call,
        null,
        nautilus::val<uint64_t>(std::bit_cast<uint64_t>(kernel)),
        pointers[Index]...,
        out);
}

/// The argument naming a variable-sized value, written in its slot
void nameArgument(int8_t* slot, const uint64_t size, const int8_t* content)
{
    const MeosRuntime::Argument argument{.size = size, .content = content};
    std::memcpy(slot, &argument, sizeof(argument));
}

/// Whether the type is a STRUCT whose one field is a VECTOR, as Leo's TemporalPointSequence is
bool isVectorStructType(const DataType& type)
{
    return type.type == DataType::Type::STRUCT and type.fields.size() == 1 and type.fields[0].second.type == DataType::Type::VECTOR;
}

/// Whether the type is a STRUCT whose fields are all numbers, as Leo's TemporalPoint is
bool isFixedStructType(const DataType& type)
{
    return type.type == DataType::Type::STRUCT and not type.fields.empty()
        and std::ranges::all_of(type.fields, [](const auto& field) { return field.second.isNumeric(); });
}

/// The function called with the C++ type of a number type, for a type that is a number
template <typename Function>
bool withNumberType(const DataType::Type type, Function&& function)
{
    switch (type)
    {
        case DataType::Type::UINT8: function.template operator()<uint8_t>(); return true;
        case DataType::Type::UINT16: function.template operator()<uint16_t>(); return true;
        case DataType::Type::UINT32: function.template operator()<uint32_t>(); return true;
        case DataType::Type::UINT64: function.template operator()<uint64_t>(); return true;
        case DataType::Type::INT8: function.template operator()<int8_t>(); return true;
        case DataType::Type::INT16: function.template operator()<int16_t>(); return true;
        case DataType::Type::INT32: function.template operator()<int32_t>(); return true;
        case DataType::Type::INT64: function.template operator()<int64_t>(); return true;
        case DataType::Type::FLOAT32: function.template operator()<float>(); return true;
        case DataType::Type::FLOAT64: function.template operator()<double>(); return true;
        case DataType::Type::BOOLEAN: function.template operator()<bool>(); return true;
        case DataType::Type::CHAR: function.template operator()<char>(); return true;
        default: return false;
    }
}

/// A constant number, as the argument a kernel reads: written in its slot in the type the signature states, cast as
/// castToType casts the value of a record
struct ConstantNumber
{
    DataType::Type type;
    std::array<int8_t, sizeof(MeosRuntime::Argument)> bytes{};
};

template <typename T>
std::optional<ConstantNumber> literalNumber(const PhysicalFunction& function, const DataType::Type type)
{
    if (const auto constant = function.tryGetAs<ConstantValuePhysicalFunction<T>>())
    {
        ConstantNumber number{.type = type, .bytes = {}};
        const T value = constant.value()->getValue();
        std::memcpy(number.bytes.data(), &value, sizeof(T));
        return number;
    }
    return std::nullopt;
}

/// The number a literal of any number type holds, with the type it holds it in
std::optional<ConstantNumber> literalNumber(const PhysicalFunction& function)
{
    std::optional<ConstantNumber> found;
    for (const auto type :
         {DataType::Type::UINT8,
          DataType::Type::UINT16,
          DataType::Type::UINT32,
          DataType::Type::UINT64,
          DataType::Type::INT8,
          DataType::Type::INT16,
          DataType::Type::INT32,
          DataType::Type::INT64,
          DataType::Type::FLOAT32,
          DataType::Type::FLOAT64,
          DataType::Type::BOOLEAN,
          DataType::Type::CHAR})
    {
        withNumberType(type, [&]<typename T>() { found = found ? found : literalNumber<T>(function, type); });
    }
    return found;
}

/// The number cast from the type it is held in to the type the kernel reads
std::optional<ConstantNumber> castNumber(const ConstantNumber& number, const DataType::Type target)
{
    std::optional<ConstantNumber> cast;
    withNumberType(
        number.type,
        [&]<typename From>()
        {
            From value;
            std::memcpy(&value, number.bytes.data(), sizeof(From));
            withNumberType(
                target,
                [&]<typename To>()
                {
                    ConstantNumber result{.type = target, .bytes = {}};
                    const auto converted = static_cast<To>(value);
                    std::memcpy(result.bytes.data(), &converted, sizeof(To));
                    cast = result;
                });
        });
    return cast;
}

/// The kernel called directly, outside a query, on the argument slots and the slot of a number it answers
template <typename Kernel, size_t... Index>
int8_t* callDirectly(Kernel kernel, std::vector<std::array<int8_t, sizeof(MeosRuntime::Argument)>>& slots, int8_t* out, std::index_sequence<Index...>)
{
    return kernel(slots[Index].data()..., out);
}

/// Whether the kernel answered no value
bool answeredAbsent(const int8_t* answer)
{
    return answer == MeosRuntime::absent();
}

/// The length of the value a kernel answers, 0 for none
uint64_t answeredLength(const int8_t* answer)
{
    uint32_t length = 0;
    if (answer != nullptr and not answeredAbsent(answer))
    {
        std::memcpy(&length, answer, sizeof(length));
    }
    return length;
}

/// The bytes of the value a kernel answers copied where they are kept, and the answer freed
void keepAnswer(int8_t* destination, int8_t* answer, const uint64_t length)
{
    if (answer != nullptr and not answeredAbsent(answer))
    {
        std::memcpy(destination, answer + sizeof(uint32_t), length);
        std::free(answer);
    }
}
}

MeosPhysicalFunction::MeosPhysicalFunction(
    MeosKernel kernel,
    std::vector<DataType::Type> argumentTypes,
    const DataType::Type resultType,
    const bool answersNone,
    std::vector<PhysicalFunction> arguments,
    std::vector<DataType> inputTypes,
    DataType outputType)
    : kernel(kernel)
    , argumentTypes(std::move(argumentTypes))
    , resultType(resultType)
    , answersNone(answersNone)
    , arguments(std::move(arguments))
    , inputTypes(std::move(inputTypes))
    , outputType(std::move(outputType))
{
    PRECONDITION(this->argumentTypes.size() == this->arguments.size(), "a MEOS function takes one argument per type of its signature");
    PRECONDITION(this->inputTypes.size() == this->arguments.size(), "a MEOS function knows the data type of each argument");
    fold();
}

void MeosPhysicalFunction::fold()
{
    /// A call of no argument is left to the query, as a function reading no value may answer differently each time
    if (arguments.empty())
    {
        return;
    }
    Folded folded;
    folded.nullable = answersNone;
    folded.type = resultType;
    /// Each argument's slot, and the bytes a variable-sized one names, which outlive the call
    std::vector<std::array<int8_t, sizeof(MeosRuntime::Argument)>> slots(arguments.size());
    for (size_t i = 0; i < arguments.size(); ++i)
    {
        const auto inner = arguments[i].tryGetAs<MeosPhysicalFunction>();
        const Folded* innerAnswer = inner ? inner.value()->folded() : nullptr;
        if (innerAnswer != nullptr)
        {
            folded.nullable = folded.nullable or innerAnswer->nullable;
            folded.null = folded.null or innerAnswer->null;
        }
        if (argumentTypes[i] == DataType::Type::VARSIZED)
        {
            if (isVectorStructType(inputTypes[i]) or isFixedStructType(inputTypes[i]))
            {
                return;
            }
            const std::vector<int8_t>* bytes = nullptr;
            if (const auto literal = arguments[i].tryGetAs<ConstantValueVariableSizePhysicalFunction>())
            {
                bytes = &literal.value()->getData();
            }
            else if (innerAnswer != nullptr and innerAnswer->type == DataType::Type::VARSIZED)
            {
                bytes = &innerAnswer->bytes;
            }
            else
            {
                return;
            }
            nameArgument(slots[i].data(), bytes->size(), bytes->data());
            continue;
        }
        std::optional<ConstantNumber> number = literalNumber(arguments[i]);
        if (not number and innerAnswer != nullptr and innerAnswer->type != DataType::Type::VARSIZED)
        {
            ConstantNumber held{.type = innerAnswer->type, .bytes = {}};
            std::memcpy(held.bytes.data(), innerAnswer->bytes.data(), std::min(held.bytes.size(), innerAnswer->bytes.size()));
            number = held;
        }
        if (not number)
        {
            return;
        }
        const auto cast = castNumber(*number, argumentTypes[i]);
        if (not cast)
        {
            return;
        }
        slots[i] = cast->bytes;
    }
    if (folded.null)
    {
        /// An argument folded to no value: the call answers none without calling the kernel, as it does in a query
        folded.bytes.assign(sizeof(int64_t), 0);
        answer = std::make_shared<const Folded>(std::move(folded));
        return;
    }
    std::array<int8_t, sizeof(int64_t)> out{};
    int8_t* answered = nullptr;
    try
    {
        answered = std::visit(
            [&]<typename Kernel>(Kernel typedKernel)
            { return callDirectly(typedKernel, slots, out.data(), std::make_index_sequence<KernelArity<Kernel>::value>{}); },
            kernel);
    }
    catch (...)
    {
        /// The call fails: left to the query, which raises the error when it runs, as it does unfolded
        return;
    }
    if (answersNone and answeredAbsent(answered))
    {
        folded.null = true;
        folded.bytes.assign(sizeof(int64_t), 0);
    }
    else if (resultType != DataType::Type::VARSIZED)
    {
        folded.bytes.assign(out.begin(), out.end());
    }
    else
    {
        const auto length = answeredLength(answered);
        folded.bytes.resize(length);
        keepAnswer(folded.bytes.data(), answered, length);
    }
    answer = std::make_shared<const Folded>(std::move(folded));
}

VarVal MeosPhysicalFunction::answerOf(VariableSizedData value, const bool nullable, const nautilus::val<bool>& null, ArenaRef& arena) const
{
    if (not isMeosStructType(outputType))
    {
        return VarVal{value, nullable, null};
    }
    /// A MEOS answer is wrapped into the STRUCT of its type, laid out as ConstructStructPhysicalFunction lays one
    const nautilus::val<int8_t*> cell = arena.allocateMemory(nautilus::val<size_t>(outputType.getSizeInBytesWithoutNull()));
    const StructData wrapped{cell, outputType.fields};
    wrapped.writeAt(size_t{0}, VarVal{value, false, nautilus::val<bool>(false)});
    return VarVal{wrapped, nullable, null};
}

VarVal MeosPhysicalFunction::executeFolded(ArenaRef& arena) const
{
    /// The answer is read where the function keeps it, a constant of the compiled query
    /// NOLINTBEGIN(cppcoreguidelines-pro-type-const-cast) - the answer is read, never written
    auto* bytes = const_cast<int8_t*>(answer->bytes.data());
    /// NOLINTEND(cppcoreguidelines-pro-type-const-cast)
    const nautilus::val<bool> null = answer->null;
    const auto isNullable = answer->nullable ? DataType::NULLABLE::IS_NULLABLE : DataType::NULLABLE::NOT_NULLABLE;
    if (resultType != DataType::Type::VARSIZED)
    {
        return VarVal::readVarValFromMemory(nautilus::val<int8_t*>(bytes), DataType{resultType, isNullable}, null);
    }
    return answerOf(VariableSizedData(nautilus::val<int8_t*>(bytes), nautilus::val<uint64_t>(answer->bytes.size())), answer->nullable, null, arena);
}

VarVal MeosPhysicalFunction::execute(const Record& record, ArenaRef& arena) const
{
    if (answer)
    {
        return executeFolded(arena);
    }
    std::vector<VarVal> values;
    values.reserve(arguments.size());
    bool nullable = false;
    nautilus::val<bool> null = false;
    for (const auto& argument : arguments)
    {
        auto value = argument.execute(record, arena);
        if (value.isNullable())
        {
            nullable = true;
            null = null or value.isNull();
        }
        values.push_back(std::move(value));
    }
    nullable = nullable or answersNone;
    const auto isNullable = nullable ? DataType::NULLABLE::IS_NULLABLE : DataType::NULLABLE::NOT_NULLABLE;

    std::vector<nautilus::val<int8_t*>> pointers;
    pointers.reserve(values.size());
    for (size_t i = 0; i < values.size(); ++i)
    {
        auto slot = arena.allocateMemory(nautilus::val<size_t>(sizeof(MeosRuntime::Argument)));
        if (argumentTypes[i] == DataType::Type::VARSIZED)
        {
            if (isVectorStructType(inputTypes[i]))
            {
                /// A STRUCT whose one field is a VECTOR (Leo's TemporalPointSequence {sequence: VECTOR<TemporalPoint>}): the
                /// kernel takes the bytes of its elements, laid one after the other
                const auto elements = values[i].getRawValueAs<StructData>().at(size_t{0}).getRawValueAs<VectorData>();
                const nautilus::val<uint64_t> elementSize = inputTypes[i].fields[0].second.elementType->getSizeInBytesWithoutNull();
                nautilus::invoke(nameArgument, slot, elements.getNumElements() * elementSize, elements.getRawPtr());
                pointers.emplace_back(slot);
                continue;
            }
            if (isFixedStructType(inputTypes[i]))
            {
                /// A STRUCT of fixed-size fields that is no MEOS type (Leo's TemporalPoint {lon, lat, ts}): the kernel takes
                /// its bytes, laid inline one field after the other
                const auto fields = values[i].getRawValueAs<StructData>();
                const nautilus::val<uint64_t> size = inputTypes[i].getSizeInBytesWithoutNull();
                nautilus::invoke(nameArgument, slot, size, fields.getRawPtr());
                pointers.emplace_back(slot);
                continue;
            }
            /// A MEOS type is its STRUCT {meos: VARSIZED}: the kernel takes the bytes of its one field
            const auto data = isMeosStructType(inputTypes[i])
                ? values[i].getRawValueAs<StructData>().at(size_t{0}).getRawValueAs<VariableSizedData>()
                : values[i].getRawValueAs<VariableSizedData>();
            nautilus::invoke(nameArgument, slot, data.getSize(), data.getContent());
        }
        else
        {
            values[i].castToType(argumentTypes[i]).writeToMemory(slot);
        }
        pointers.emplace_back(slot);
    }
    const auto out = arena.allocateMemory(nautilus::val<size_t>(sizeof(int64_t)));
    const auto kernelAnswer = std::visit(
        [&]<typename Kernel>(Kernel typedKernel)
        { return callKernel(typedKernel, null, pointers, out, std::make_index_sequence<KernelArity<Kernel>::value>{}); },
        kernel);
    if (answersNone)
    {
        null = null or nautilus::invoke(answeredAbsent, kernelAnswer);
    }
    if (resultType != DataType::Type::VARSIZED)
    {
        return VarVal::readVarValFromMemory(out, DataType{resultType, isNullable}, null);
    }
    const auto length = nautilus::invoke(answeredLength, kernelAnswer);
    auto result = arena.allocateVariableSizedData(length);
    nautilus::invoke(keepAnswer, result.getContent(), kernelAnswer, length);
    return answerOf(result, nullable, null, arena);
}

}
