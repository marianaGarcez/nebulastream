# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Create MEOS plugin library
add_library(nes-meos STATIC MEOSWrapper.cpp MEOSUtil.cpp)
add_subdirectory(Types)

# Set include directories
target_include_directories(nes-meos
        PUBLIC include
        PUBLIC .
)

# Link with MEOS library
# Check if meos variables are available from parent scope
if(NOT DEFINED meos OR NOT DEFINED meos_INCLUDE_DIR)
    # If not found in parent scope, find it here
    find_package(meos REQUIRED)
endif()

if(meos AND meos_INCLUDE_DIR)
    target_link_libraries(nes-meos PUBLIC ${meos})
    target_include_directories(nes-meos PUBLIC ${meos_INCLUDE_DIR})
    # Also link MEOS dependencies
    find_package(PkgConfig REQUIRED)
    pkg_check_modules(GEOS REQUIRED geos)
    pkg_check_modules(PROJ REQUIRED proj)
    find_library(GSL_LIB gsl)
    find_library(JSON_C_LIB json-c)
    target_link_libraries(nes-meos PUBLIC ${GEOS_LIBRARIES} ${PROJ_LIBRARIES} ${GSL_LIB} ${JSON_C_LIB})
else()
    message(FATAL_ERROR "MEOS library not found. meos=${meos}, meos_INCLUDE_DIR=${meos_INCLUDE_DIR}")
endif()

# Link with NebulaStream dependencies  
target_link_libraries(nes-meos PUBLIC nes-common nes-data-types)

# Add to build_all_plugins target
add_dependencies(build_all_plugins nes-meos)

# ---------------------------------------------------------------------------------------------------------------------
# The MEOS functions and types generated from the MEOS catalog (tools/codegen/codegen_nebula_sql.py, ported from
# MobilityNebula) into Generated/, over the hand-written runtime in Runtime/ and include/.
#
# The types, the logical functions and their registration are linked into the logical operators; the kernels and the
# physical functions into the physical operators. Each library is linked whole, as the glue of a registry is, so that
# the initializers describing the entries to the plugin loader are kept, and sees its owner compile-only, as the glue
# does, so that the cycle between the two static libraries does not link it twice (cmake/RuntimeRegistrationUtil.cmake).
# ---------------------------------------------------------------------------------------------------------------------
find_package(reflectcpp CONFIG REQUIRED)

# Headers of the MEOS families the generated code includes: meos_h3.h includes <h3api.h>, which H3 installs in an h3
# subdirectory; libmeos' headers are read as system headers by every target linking the plugin
find_path(H3_INCLUDE_DIR NAMES h3api.h PATH_SUFFIXES h3)
if (H3_INCLUDE_DIR)
    target_include_directories(nes-meos SYSTEM PUBLIC ${H3_INCLUDE_DIR})
endif ()

add_library(nes-meos-logical STATIC Runtime/MeosLogicalRegistration.cpp Runtime/MeosLogicalFunction.cpp
        Runtime/MeosAggregationLogicalFunction.cpp Runtime/MeosCustomAggregations.cpp Runtime/MeosCustomFunctions.cpp)
target_link_libraries(nes-meos-logical PUBLIC nes-meos PRIVATE $<COMPILE_ONLY:nes-logical-operators> reflectcpp::reflectcpp)
link_plugin_library(nes-logical-operators "$<LINK_LIBRARY:WHOLE_ARCHIVE,nes-meos-logical>")

add_library(nes-meos-physical STATIC Runtime/MeosPhysicalFunction.cpp Runtime/MeosAggregationPhysicalFunction.cpp
        Runtime/MeosCustomAggregationKernels.cpp Runtime/MeosCustomFunctionKernels.cpp)
# Each generated kernel file holds ~250 kernels over the MEOS headers and needs several GB to compile; compiling them
# all at once exhausts the memory of a typical dev container, so Ninja runs at most NES_MEOS_KERNEL_JOBS of them in
# parallel (the rest of the build keeps its full parallelism)
set(NES_MEOS_KERNEL_JOBS 2 CACHE STRING "Parallel compile jobs for the generated MEOS kernels")
# Appended at the end of the top-level configure: cmake/CodeCoverage.cmake sets JOB_POOLS outright (not appending)
cmake_language(DEFER DIRECTORY ${CMAKE_SOURCE_DIR} CALL set_property GLOBAL APPEND PROPERTY JOB_POOLS
        "meos_kernels=${NES_MEOS_KERNEL_JOBS}")
set_target_properties(nes-meos-physical nes-meos-logical PROPERTIES JOB_POOL_COMPILE meos_kernels)
target_link_libraries(nes-meos-physical PUBLIC nes-meos PRIVATE $<COMPILE_ONLY:nes-physical-operators>)
link_plugin_library(nes-physical-operators "$<LINK_LIBRARY:WHOLE_ARCHIVE,nes-meos-physical>")

add_subdirectory(Generated/DataTypes)
add_subdirectory(Generated/Functions)
add_subdirectory(Generated/Aggregations)
