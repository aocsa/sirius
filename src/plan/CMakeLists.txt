target_sources(
  sirius_objects PRIVATE execution.cpp port_contract.cpp prepare.cpp
                         stage_plans.cpp waiting_scan.cpp)
# The stage reader builds its plans with the C++ plan wrapper, which is C++23.
# The flag comes after the target's own, and the last one counts.
set_source_files_properties(stage_plans.cpp TARGET_DIRECTORY sirius_objects
                            PROPERTIES COMPILE_OPTIONS "-std=gnu++23")
