# ─── shared_protocol: header-only interface library ──────────────────────────
# All other modules depend on this. No compiled sources — just headers.

add_library(shared_protocol INTERFACE)

target_include_directories(shared_protocol
    INTERFACE
        ${CMAKE_CURRENT_SOURCE_DIR}/include
)

# Require C++20 for std::span, concepts, [[likely]] etc.
target_compile_features(shared_protocol INTERFACE cxx_std_20)
