cmake_minimum_required(VERSION 2.8.12...3.5)
project(mydumper)
file(READ "VERSION" ver_str)
string(REGEX MATCH "ver=\"([^\"]+)\"" _ ${ver_str})
set(ver ${CMAKE_MATCH_1})
string(REGEX MATCH "rev=\"([^\"]+)\"" _ ${ver_str})
set(rev ${CMAKE_MATCH_1})
set(VERSION "${ver}-${rev}")
set(ARCHIVE_NAME "${CMAKE_PROJECT_NAME}-${VERSION}")

#Required packages
set(CMAKE_MODULE_PATH ${CMAKE_SOURCE_DIR}/cmake/modules)
find_package(MySQL)
find_package(ZLIB)
find_package(GLIB2)
find_package(PCRE2)
# find_package(JeMalloc)

#if (NOT JEMALLOC_FOUND)
#    MESSAGE(WARNING "Could not find JeMalloc library")
#endif ()

if (NOT MYSQL_FOUND)
    MESSAGE(FATAL_ERROR "Could not find MySQL or MariaDB client libraries")
endif ()

#option(BUILD_DOCS "Build the documentation" ON)

#if (BUILD_DOCS)
#  add_subdirectory(docs)
#endif (BUILD_DOCS)

if (PC_GLIB2_VERSION VERSION_GREATER "2.51")
  option(WITH_GLIB_uuid_string_random "uuid_string_random not available" ON)
endif (PC_GLIB2_VERSION VERSION_GREATER "2.51")

#if (PC_GLIB2_VERSION VERSION_LESS "2.68")
#	MESSAGE(FATAL_ERROR "GLIB version lower than 2.68")
#endif (PC_GLIB2_VERSION VERSION_LESS "2.68")

option(WITH_SSL "Build SSL support" ON)
if (MARIADB_FOUND AND NOT MARIADB_SSL AND WITH_SSL)
    message(WARNING "MariaDB was not build with SSL so cannot turn SSL on")
    set(WITH_SSL OFF)
endif()

set(CMAKE_C_FLAGS "-std=gnu99 -Wall -Wno-deprecated-declarations -Wunused -Wwrite-strings -Wno-strict-aliasing -Wextra -Wshadow -g -Werror ${MYSQL_CFLAGS}")
include_directories(${CMAKE_SOURCE_DIR}/src ${MYSQL_INCLUDE_DIR} ${GLIB2_INCLUDE_DIR} ${PCRE2_INCLUDE_DIR} ${ZLIB_INCLUDE_DIRS} )

OPTION(WITH_ASAN "Build with ASAN" OFF)
OPTION(WITH_TSAN "Build with TSAN" OFF)
OPTION(WITH_TSAN "Build with CircleCI" OFF)

IF(WITH_ASAN AND WITH_TSAN)
    MESSAGE(FATAL_ERROR "Cannot use ASAN and TSAN at the same time")
ENDIF()

IF(WITH_ASAN)
    add_compile_options(-fsanitize=address -fno-omit-frame-pointer)
#    add_link_options(-fsanitize=address -fno-omit-frame-pointer)
    set (CMAKE_EXE_LINKER_FLAGS "-fsanitize=address -fno-omit-frame-pointer")
    set (CMAKE_SHARED_LINKER_FLAGS "-fsanitize=address -fno-omit-frame-pointer")
    set (CMAKE_STATIC_LINKER_FLAGS "-fsanitize=address -fno-omit-frame-pointer")
ELSEIF(WITH_TSAN)
    add_compile_options(-fsanitize=thread -fno-omit-frame-pointer)
#    add_link_options(-fsanitize=thread -fno-omit-frame-pointer)
    set (CMAKE_EXE_LINKER_FLAGS "-fsanitize=thread -fno-omit-frame-pointer")
    set (CMAKE_SHARED_LINKER_FLAGS "-fsanitize=thread -fno-omit-frame-pointer")
    set (CMAKE_STATIC_LINKER_FLAGS "-fsanitize=thread -fno-omit-frame-pointer")
ELSE()
#    add_compile_options(-O3)
#    add_link_options(-O3)
#    set (CMAKE_SHARED_LINKER_FLAGS "-O3")
ENDIF()

if (NOT CMAKE_INSTALL_PREFIX)
  SET(CMAKE_INSTALL_PREFIX "/usr/local" CACHE STRING "Install path" FORCE)
endif (NOT CMAKE_INSTALL_PREFIX)
MARK_AS_ADVANCED(CMAKE)

# Directory where mydumper.cnf are installed, and where
# mydumper/myloader look for the default configuration file. A relative path
# is interpreted relative to CMAKE_INSTALL_PREFIX.
SET(MYDUMPER_SYSCONFDIR "/etc" CACHE STRING "Directory for mydumper.cnf")
if (IS_ABSOLUTE "${MYDUMPER_SYSCONFDIR}")
  SET(MYDUMPER_FULL_SYSCONFDIR "${MYDUMPER_SYSCONFDIR}")
else ()
  SET(MYDUMPER_FULL_SYSCONFDIR "${CMAKE_INSTALL_PREFIX}/${MYDUMPER_SYSCONFDIR}")
endif ()
SET(DEFAULTS_FILE "${MYDUMPER_FULL_SYSCONFDIR}/mydumper.cnf")
MESSAGE(STATUS "Default configuration file: ${DEFAULTS_FILE}")

CONFIGURE_FILE(${CMAKE_CURRENT_SOURCE_DIR}/config.h.in ${CMAKE_CURRENT_SOURCE_DIR}/src/config.h )
SET( SHARED_SRCS src/server_detect.c src/connection.c src/logging.c src/set_verbose.c src/common.c src/tables_skiplist.c src/tables_includelist.c src/regex.c src/common_options.c src/pmm_thread.c src/checksum.c src/signal_prompt.c )
SET( MYDUMPER_SRCS src/mydumper/mydumper.c ${SHARED_SRCS} src/mydumper/mydumper_pmm.c src/mydumper/mydumper_start_dump.c src/mydumper/mydumper_jobs.c src/mydumper/mydumper_common.c src/mydumper/mydumper_stream.c src/mydumper/mydumper_database.c src/mydumper/mydumper_table.c src/mydumper/mydumper_working_thread.c src/mydumper/mydumper_daemon_thread.c src/mydumper/mydumper_exec_command.c src/mydumper/mydumper_masquerade.c src/mydumper/mydumper_chunks.c src/mydumper/mydumper_write.c src/mydumper/mydumper_escape.c src/mydumper/mydumper_arguments.c src/mydumper/mydumper_integer_chunks.c src/mydumper/mydumper_string_chunks.c src/mydumper/mydumper_string_planner.c src/mydumper/mydumper_string_planner_utils.c src/mydumper/mydumper_partition_chunks.c src/mydumper/mydumper_file_handler.c src/mydumper/mydumper_create_jobs.c )
SET( MYLOADER_SRCS src/myloader/myloader.c ${SHARED_SRCS} src/myloader/myloader_pmm.c src/myloader/myloader_stream.c src/myloader/myloader_mysqldump.c src/myloader/myloader_process.c src/myloader/myloader_common.c src/myloader/myloader_directory.c src/myloader/myloader_restore.c src/myloader/myloader_restore_job.c src/myloader/myloader_checkpoint.c src/myloader/myloader_control_job.c src/myloader/myloader_process_filename.c src/myloader/myloader_process_file_type.c src/myloader/myloader_arguments.c src/myloader/myloader_worker_index.c src/myloader/myloader_worker_schema.c src/myloader/myloader_worker_loader.c src/myloader/myloader_worker_post.c src/myloader/myloader_database.c src/myloader/myloader_worker_loader_main.c src/myloader/myloader_table.c src/myloader/myloader_view.c src/myloader/myloader_encryption_utils.c)

add_executable(mydumper ${MYDUMPER_SRCS})
add_executable(myloader ${MYLOADER_SRCS})

# Find OpenSSL - use modern imported targets if available (CMake 3.4+), otherwise fall back to variables
find_package(OpenSSL REQUIRED)
if (TARGET OpenSSL::SSL)
  set(OPENSSL_LINK_LIBRARIES OpenSSL::SSL OpenSSL::Crypto)
else ()
  set(OPENSSL_LINK_LIBRARIES ${OPENSSL_SSL_LIBRARY} ${OPENSSL_CRYPTO_LIBRARY})
  include_directories(${OPENSSL_INCLUDE_DIR})
endif ()

if (NOT JEMALLOC_FOUND)
  target_link_libraries(mydumper ${MYSQL_LIBRARIES} ${GLIB2_LIBRARIES} ${GTHREAD2_LIBRARIES} ${GIO2_LIBRARIES} ${GOBJECT2_LIBRARIES} ${PCRE2_LIBRARY} ${ZLIB_LIBRARIES} stdc++ m ${OPENSSL_LINK_LIBRARIES})
  target_link_libraries(myloader ${MYSQL_LIBRARIES} ${GLIB2_LIBRARIES} ${GTHREAD2_LIBRARIES} ${PCRE2_LIBRARY} ${ZLIB_LIBRARIES} stdc++ ${OPENSSL_LINK_LIBRARIES})
else ()
  target_link_libraries(mydumper ${JEMALLOC_LIBRARIES} ${MYSQL_LIBRARIES} ${GLIB2_LIBRARIES} ${GTHREAD2_LIBRARIES} ${GIO2_LIBRARIES} ${GOBJECT2_LIBRARIES} ${PCRE2_LIBRARY} ${ZLIB_LIBRARIES} stdc++ m ${OPENSSL_LINK_LIBRARIES})
  target_link_libraries(myloader ${JEMALLOC_LIBRARIES} ${MYSQL_LIBRARIES} ${GLIB2_LIBRARIES} ${GTHREAD2_LIBRARIES} ${PCRE2_LIBRARY} ${ZLIB_LIBRARIES} stdc++ ${OPENSSL_LINK_LIBRARIES})

endif ()

INSTALL(TARGETS mydumper myloader
  RUNTIME DESTINATION bin
)

INSTALL(FILES mydumper.cnf myloader.cnf
  DESTINATION ${MYDUMPER_FULL_SYSCONFDIR}
  COMPONENT config
)

add_custom_target(dist
  COMMAND git archive --format=tar.gz --prefix=${ARCHIVE_NAME}/
  -o ${CMAKE_BINARY_DIR}/${ARCHIVE_NAME}.tar.gz HEAD
    WORKING_DIRECTORY ${CMAKE_SOURCE_DIR})

OPTION(RUN_CPPCHECK "Run cppcheck" OFF)

enable_testing()

add_executable(test_global_variables_rollback test/unit/test_global_variables_rollback.c src/common.c)
target_compile_options(test_global_variables_rollback PRIVATE -ffunction-sections -fdata-sections -fvisibility=hidden)
set_property(TARGET test_global_variables_rollback APPEND_STRING PROPERTY LINK_FLAGS " -Wl,--gc-sections")
target_link_libraries(test_global_variables_rollback ${GLIB2_LIBRARIES} ${PCRE2_LIBRARY})
add_test(NAME global_variables_rollback COMMAND test_global_variables_rollback)

add_executable(test_alter_table_termination test/unit/test_alter_table_termination.c src/common.c)
target_compile_options(test_alter_table_termination PRIVATE -ffunction-sections -fdata-sections -fvisibility=hidden)
set_property(TARGET test_alter_table_termination APPEND_STRING PROPERTY LINK_FLAGS " -Wl,--gc-sections")
target_link_libraries(test_alter_table_termination ${GLIB2_LIBRARIES} ${PCRE2_LIBRARY})
add_test(NAME alter_table_termination COMMAND test_alter_table_termination)

# Issue #2301: the engine of a CREATE TABLE without ENGINE= (ANSI mode) and the
# engine= per-table option.
add_executable(test_create_table_engine test/unit/test_create_table_engine.c src/common.c)
target_compile_options(test_create_table_engine PRIVATE -ffunction-sections -fdata-sections -fvisibility=hidden)
set_property(TARGET test_create_table_engine APPEND_STRING PROPERTY LINK_FLAGS " -Wl,--gc-sections")
target_link_libraries(test_create_table_engine ${GLIB2_LIBRARIES} ${PCRE2_LIBRARY})
add_test(NAME create_table_engine COMMAND test_create_table_engine)
add_executable(test_check_constraint_split test/unit/test_check_constraint_split.c src/common.c)
target_compile_options(test_check_constraint_split PRIVATE -ffunction-sections -fdata-sections -fvisibility=hidden)
set_property(TARGET test_check_constraint_split APPEND_STRING PROPERTY LINK_FLAGS " -Wl,--gc-sections")
target_link_libraries(test_check_constraint_split ${GLIB2_LIBRARIES} ${PCRE2_LIBRARY})
add_test(NAME check_constraint_split COMMAND test_check_constraint_split)
# --skip-indexes and --skip-constraints with types and names (#2469)
add_executable(test_skip_filter test/unit/test_skip_filter.c src/common.c)
target_compile_options(test_skip_filter PRIVATE -ffunction-sections -fdata-sections -fvisibility=hidden)
set_property(TARGET test_skip_filter APPEND_STRING PROPERTY LINK_FLAGS " -Wl,--gc-sections")
target_link_libraries(test_skip_filter ${GLIB2_LIBRARIES} ${PCRE2_LIBRARY})
add_test(NAME skip_filter COMMAND test_skip_filter)

# Issue #2302: a failed config file section parse must not revert options set
# by earlier parses.
add_executable(test_config_section_parse test/unit/test_config_section_parse.c src/common.c src/common_options.c src/logging.c)
target_compile_options(test_config_section_parse PRIVATE -ffunction-sections -fdata-sections -fvisibility=hidden)
set_property(TARGET test_config_section_parse APPEND_STRING PROPERTY LINK_FLAGS " -Wl,--gc-sections")
target_link_libraries(test_config_section_parse ${GLIB2_LIBRARIES} ${PCRE2_LIBRARY} ${MYSQL_LIBRARIES} ${ZLIB_LIBRARIES} stdc++ ${OPENSSL_LINK_LIBRARIES})
add_test(NAME config_section_parse COMMAND test_config_section_parse)

# --include-from-file: CRLF line endings, trailing whitespace and blank lines,
# and a file that cannot be read.
add_executable(test_include_from_file test/unit/test_include_from_file.c src/tables_includelist.c src/common.c src/common_options.c src/logging.c)
target_compile_options(test_include_from_file PRIVATE -ffunction-sections -fdata-sections -fvisibility=hidden)
set_property(TARGET test_include_from_file APPEND_STRING PROPERTY LINK_FLAGS " -Wl,--gc-sections")
target_link_libraries(test_include_from_file ${GLIB2_LIBRARIES} ${PCRE2_LIBRARY} ${MYSQL_LIBRARIES} ${ZLIB_LIBRARIES} stdc++ ${OPENSSL_LINK_LIBRARIES})
add_test(NAME include_from_file COMMAND test_include_from_file)

# Issue #2229: --threads defaults to 80% of the CPUs, --threads without value
# means all the CPUs.
add_executable(test_threads_option test/unit/test_threads_option.c src/common.c src/common_options.c src/logging.c)
target_compile_options(test_threads_option PRIVATE -ffunction-sections -fdata-sections -fvisibility=hidden)
set_property(TARGET test_threads_option APPEND_STRING PROPERTY LINK_FLAGS " -Wl,--gc-sections")
target_link_libraries(test_threads_option ${GLIB2_LIBRARIES} ${PCRE2_LIBRARY} ${MYSQL_LIBRARIES} ${ZLIB_LIBRARIES} stdc++ ${OPENSSL_LINK_LIBRARIES})
add_test(NAME threads_option COMMAND test_threads_option)

# --throttle: the sleep doubles up to the limit in microseconds (60 seconds by
# default).
add_executable(test_throttle_option test/unit/test_throttle_option.c src/common.c src/common_options.c src/logging.c)
target_compile_options(test_throttle_option PRIVATE -ffunction-sections -fdata-sections -fvisibility=hidden)
set_property(TARGET test_throttle_option APPEND_STRING PROPERTY LINK_FLAGS " -Wl,--gc-sections")
target_link_libraries(test_throttle_option ${GLIB2_LIBRARIES} ${PCRE2_LIBRARY} ${MYSQL_LIBRARIES} ${ZLIB_LIBRARIES} stdc++ ${OPENSSL_LINK_LIBRARIES})
add_test(NAME throttle_option COMMAND test_throttle_option)

# Issue #2282: removed options warn instead of failing, on the command line and
# in the config file.
add_executable(test_removed_options test/unit/test_removed_options.c src/common.c src/common_options.c src/logging.c)
target_compile_options(test_removed_options PRIVATE -ffunction-sections -fdata-sections -fvisibility=hidden)
set_property(TARGET test_removed_options APPEND_STRING PROPERTY LINK_FLAGS " -Wl,--gc-sections")
target_link_libraries(test_removed_options ${GLIB2_LIBRARIES} ${PCRE2_LIBRARY} ${MYSQL_LIBRARIES} ${ZLIB_LIBRARIES} stdc++ ${OPENSSL_LINK_LIBRARIES})
add_test(NAME removed_options COMMAND test_removed_options)
add_test(NAME removed_options_binaries
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_removed_options.sh $<TARGET_FILE:myloader>)
# --strict-config (#2361): needs no server, --print-defaults exits before connecting
add_test(NAME strict_config
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_strict_config.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
# #2471: the command line wins over the config files; needs no server
add_test(NAME command_line_precedence
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_command_line_precedence.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)

# myloader takes the data files in the order of the keys, bitwise or sequential
# (#2490)
add_executable(test_restore_job_order test/unit/test_restore_job_order.c src/myloader/myloader_process.c)
target_compile_options(test_restore_job_order PRIVATE -ffunction-sections -fdata-sections -fvisibility=hidden)
set_property(TARGET test_restore_job_order APPEND_STRING PROPERTY LINK_FLAGS " -Wl,--gc-sections")
target_link_libraries(test_restore_job_order ${GLIB2_LIBRARIES} ${MYSQL_LIBRARIES} ${ZLIB_LIBRARIES} ${PCRE2_LIBRARY})
add_test(NAME restore_job_order COMMAND test_restore_job_order)

add_executable(test_checksum_routine test/unit/test_checksum_routine.c)
target_link_libraries(test_checksum_routine ${GLIB2_LIBRARIES} ${ZLIB_LIBRARIES})
add_test(NAME checksum_routine COMMAND test_checksum_routine)
add_executable(test_view_database_mapping test/unit/test_view_database_mapping.c src/myloader/myloader_view.c)
target_link_libraries(test_view_database_mapping ${GLIB2_LIBRARIES})
add_test(NAME view_database_mapping COMMAND test_view_database_mapping)
add_executable(test_checksum_view test/unit/test_checksum_view.c)
target_link_libraries(test_checksum_view ${GLIB2_LIBRARIES} ${ZLIB_LIBRARIES})
add_test(NAME checksum_view COMMAND test_checksum_view)

add_executable(test_restore_connection_loss test/unit/test_restore_connection_loss.c)
# Older CMake adds -rdynamic; hidden symbols let the linker discard untested code.
target_compile_options(test_restore_connection_loss PRIVATE -ffunction-sections -fdata-sections -fvisibility=hidden)
set_property(TARGET test_restore_connection_loss APPEND_STRING PROPERTY LINK_FLAGS " -Wl,--gc-sections")
target_link_libraries(test_restore_connection_loss ${GLIB2_LIBRARIES} ${GTHREAD2_LIBRARIES})
add_test(NAME restore_connection_loss COMMAND test_restore_connection_loss)

add_executable(test_transaction_replay test/unit/test_transaction_replay.c)
target_compile_options(test_transaction_replay PRIVATE -ffunction-sections -fdata-sections -fvisibility=hidden)
set_property(TARGET test_transaction_replay APPEND_STRING PROPERTY LINK_FLAGS " -Wl,--gc-sections")
target_link_libraries(test_transaction_replay ${GLIB2_LIBRARIES} ${GTHREAD2_LIBRARIES})
add_test(NAME transaction_replay COMMAND test_transaction_replay)

add_executable(test_index_tail_connections test/unit/test_index_tail_connections.c)
target_compile_options(test_index_tail_connections PRIVATE -ffunction-sections -fdata-sections -fvisibility=hidden)
set_property(TARGET test_index_tail_connections APPEND_STRING PROPERTY LINK_FLAGS " -Wl,--gc-sections")
target_link_libraries(test_index_tail_connections ${GLIB2_LIBRARIES} ${GTHREAD2_LIBRARIES})
add_test(NAME index_tail_connections COMMAND test_index_tail_connections)

add_executable(test_idle_connections test/unit/test_idle_connections.c)
target_compile_options(test_idle_connections PRIVATE -ffunction-sections -fdata-sections -fvisibility=hidden)
set_property(TARGET test_idle_connections APPEND_STRING PROPERTY LINK_FLAGS " -Wl,--gc-sections")
target_link_libraries(test_idle_connections ${GLIB2_LIBRARIES} ${GTHREAD2_LIBRARIES})
add_test(NAME idle_connections COMMAND test_idle_connections)

add_executable(test_trigger_checksum_flags test/unit/test_trigger_checksum_flags.c src/myloader/myloader_table.c)
target_link_libraries(test_trigger_checksum_flags ${GLIB2_LIBRARIES} ${GTHREAD2_LIBRARIES})
add_test(NAME trigger_checksum_flags COMMAND test_trigger_checksum_flags)
add_test(NAME trigger_checksum_skip_index COMMAND test_trigger_checksum_flags skip-index)
add_executable(test_per_table_object_settings test/unit/test_per_table_object_settings.c src/myloader/myloader_table.c)
target_link_libraries(test_per_table_object_settings ${GLIB2_LIBRARIES} ${GTHREAD2_LIBRARIES})
add_test(NAME per_table_object_settings COMMAND test_per_table_object_settings)

add_executable(test_cancel_dump test/unit/test_cancel_dump.c)
target_compile_options(test_cancel_dump PRIVATE -ffunction-sections -fdata-sections -fvisibility=hidden)
set_property(TARGET test_cancel_dump APPEND_STRING PROPERTY LINK_FLAGS " -Wl,--gc-sections")
target_link_libraries(test_cancel_dump ${GLIB2_LIBRARIES} ${GTHREAD2_LIBRARIES})
add_test(NAME cancel_dump COMMAND test_cancel_dump)

add_executable(test_checksum_missing test/unit/test_checksum_missing.c src/checksum.c)
target_link_libraries(test_checksum_missing ${GLIB2_LIBRARIES} ${ZLIB_LIBRARIES})
add_test(NAME checksum_missing COMMAND test_checksum_missing)

add_executable(test_checksum_view_server test/unit/test_checksum_view_server.c)
target_link_libraries(test_checksum_view_server ${GLIB2_LIBRARIES} ${MYSQL_LIBRARIES} ${ZLIB_LIBRARIES} stdc++ ${OPENSSL_LINK_LIBRARIES})

# Unit test: --use-defer livelock
# Requires only GLib (no MySQL). Link with -DUSE_DEFER_FIX to test the fixed
# code path; without it the test proves the bug (exits non-zero).
add_executable(test_use_defer_livelock test/unit/test_use_defer_livelock.c)
target_include_directories(test_use_defer_livelock PRIVATE ${GLIB2_INCLUDE_DIR})
target_link_libraries(test_use_defer_livelock ${GLIB2_LIBRARIES})
# -DUSE_DEFER_FIX tells the test to exercise the fixed JOB_DEFER handler path.
target_compile_definitions(test_use_defer_livelock PRIVATE USE_DEFER_FIX)
add_test(NAME use_defer_livelock COMMAND test_use_defer_livelock)

add_test(NAME myloader_aws_session
  COMMAND ${CMAKE_SOURCE_DIR}/test/test_myloader_aws_session.sh $<TARGET_FILE:myloader>)

# --debug and --verbose 4 must agree in mydumper and myloader (issue #2343). Needs no server.
add_test(NAME verbose_debug
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_verbose_debug.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)

add_executable(test_string_pk_planner_utils
  test/unit/test_string_pk_planner_utils.c
  src/mydumper/mydumper_string_planner_utils.c)
target_include_directories(test_string_pk_planner_utils PRIVATE ${GLIB2_INCLUDE_DIR} src/mydumper)
target_link_libraries(test_string_pk_planner_utils ${GLIB2_LIBRARIES})
add_test(NAME string_pk_planner_utils COMMAND test_string_pk_planner_utils)

# Unit test: ENCRYPTION='N' removal for MariaDB targets (issue #2367). Needs only GLib.
add_executable(test_encryption_option
  test/unit/test_encryption_option.c
  src/myloader/myloader_encryption_utils.c)
target_include_directories(test_encryption_option PRIVATE ${GLIB2_INCLUDE_DIR} src/myloader)
target_link_libraries(test_encryption_option ${GLIB2_LIBRARIES})
add_test(NAME encryption_option COMMAND test_encryption_option)

# Issue #2302: a bad value in a config file given by a relative path must fail
# cleanly, not abort with a double free.
add_test(NAME config_file_double_free
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_config_file_double_free.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
# The global --partition-regex requires --split-partitions; a per table
# partition_regex does not (issue #2451). Needs no server.
add_test(NAME partition_regex_requires_split
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_partition_regex_requires_split.sh $<TARGET_FILE:mydumper>)
# A masking rule for a column that is not in the dump is reported, and is an
# error with --strict-config. Needs a MySQL-compatible server; skipped without one.
add_test(NAME config_unknown_columns
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_config_unknown_columns.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
# The masquerade functions are applied in every --format, not only in the ones
# that write INSERT statements. Needs a MySQL-compatible server; skipped without one.
add_test(NAME masquerade_formats
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_masquerade_formats.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
# --partition-per-file: each data file holds the rows of one partition, and the
# metadata maps its number to the partition (issue #2245). Needs a
# MySQL-compatible server; skipped without one.
add_test(NAME partition_per_file
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_partition_per_file.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
# _binary is written only on binary values, and only when the data files do
# not use SET NAMES binary. Needs a MySQL-compatible server; skipped without one.
add_test(NAME binary_introducer
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_binary_introducer.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
# The log has the connection settings (never the password) and the binary log
# coordinates at the default verbosity, as --stream deletes the metadata
# (issue #2296). Needs a MySQL-compatible server; skipped without one.
add_test(NAME log_connection_binlog
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_log_connection_binlog.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)

# --format=CLICKHOUSE round trip, with the profile documented in mydumper.cnf.
# Needs a MySQL-compatible server and a ClickHouse server; skipped without them.
add_test(NAME clickhouse_format
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_clickhouse_format.sh $<TARGET_FILE:mydumper> ${CMAKE_SOURCE_DIR}/mydumper.cnf $<TARGET_FILE:myloader>)

# --header-set of mydumper (issue #2479): the SET statements of the headers of
# the .sql files. Needs a MySQL-compatible server; skipped without one. Also
# dumps from ClickHouse with mydumper.cnf when one is reachable.
add_test(NAME header_set
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_header_set.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader> ${CMAKE_SOURCE_DIR}/mydumper.cnf)

# myloader into ClickHouse through its MySQL protocol port (issue #886).
# Needs a MySQL-compatible server and a ClickHouse server; skipped without them.
add_test(NAME clickhouse_myloader
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_clickhouse_myloader.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader> ${CMAKE_SOURCE_DIR}/mydumper.cnf)

# From ClickHouse into a MySQL-compatible server (issue #886): a backup with
# the ClickHouse tables of sakila, adapted by test/adapt_backup_to_target.sh
# and restored by myloader. The translation of the ClickHouse statements is
# also checked without servers.
add_test(NAME clickhouse_adapt_backup
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_clickhouse_adapt_backup.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader> ${CMAKE_SOURCE_DIR}/mydumper.cnf)
add_test(NAME clickhouse_schema_to_mysql
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_clickhouse_schema_to_mysql.sh)
add_test(NAME mysql_schema_to_clickhouse
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_mysql_schema_to_clickhouse.sh)

# A --stream restore of a compressed LOAD_DATA dump must not deadlock, and must
# fail when the stream lacks a .dat file. Needs a MySQL-compatible server;
# skipped without one.
add_test(NAME stream_load_data_deadlock
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_stream_load_data_deadlock.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
# A --stream restore with -B removes the schema-create file of a database
# dumped as mydumper_<n> once, without "Remove failed" (issue #2467). Needs a
# MySQL-compatible server; skipped without one.
add_test(NAME stream_schema_create_remove
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_stream_schema_create_remove.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)

# An ALTER TABLE during a --sync-thread-lock-mode LOCK_ALL --trx-tables dump
# must not hang the dump, the ALTER and the queries on the table (issue #2420).
# With the DDL lock the ALTER waits for the dump; without it the dump fails.
# Needs a MySQL-compatible server with performance_schema; skipped without one.
add_test(NAME alter_during_lock_all_dump
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_alter_during_lock_all_dump.sh $<TARGET_FILE:mydumper>)
add_test(NAME alter_during_lock_all_dump_skip_ddl_locks
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_alter_during_lock_all_dump.sh $<TARGET_FILE:mydumper>)
set_tests_properties(alter_during_lock_all_dump_skip_ddl_locks PROPERTIES
  ENVIRONMENT "ALTER_LOCK_ALL_TEST_EXTRA_ARGS=--skip-ddl-locks")
# --split-string-pk must dump every row of the tables whose string primary key
# it splits, whatever their collation (issue #2430). Needs a MySQL 8.0+
# compatible server; skipped without one.
add_test(NAME split_string_pk_rows
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_split_string_pk_rows.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
# --split-string-pk must finish, and dump every row once, on multicolumn keys
# whose first column is a string (issue #2508). Needs a MySQL-compatible
# server; skipped without one.
add_test(NAME split_string_pk_multicolumn
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_split_string_pk_multicolumn.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
# --rows must finish, and dump every row once, on integer primary keys that
# reach the ends of their types (issue #2466). Needs a MySQL-compatible
# server; skipped without one.
add_test(NAME integer_pk_type_limits
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_integer_pk_type_limits.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
# --rows must split the composite integer primary keys whose first column has
# few values, and dump every row once (issue #2490). Needs a MySQL-compatible
# server; skipped without one.
add_test(NAME composite_pk_few_values
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_composite_pk_few_values.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
# myloader --checkpoint-file --resume continues a restore killed while data
# files were being loaded, without losing or duplicating rows. Needs a
# MySQL-compatible server; skipped without one.
add_test(NAME myloader_checkpoint_resume
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_myloader_checkpoint_resume.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
# myloader --insert-ignore restores a dump again into a table that already
# holds some of its rows: the missing rows come back, the others are kept.
# Needs a MySQL-compatible server; skipped without one.
add_test(NAME myloader_insert_ignore
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_myloader_insert_ignore.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
# --ignore-errors=ALL (#2327): myloader goes on after a broken row, restores
# the other rows and logs where the error is, never the rows. Needs a
# MySQL-compatible server; skipped without one.
add_test(NAME ignore_errors_all
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_ignore_errors_all.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
# A compression or --exec-per-thread command that fails makes mydumper and
# myloader fail too, as a file is not complete (#2486). Needs a
# MySQL-compatible server; skipped without one.
add_test(NAME command_exit_status
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_command_exit_status.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
# The decompression commands of myloader: none outlives a myloader that fails,
# with its connections and their locks, and a LOAD DATA that is retried reads its
# file again instead of waiting forever. Needs a MySQL-compatible server; skipped
# without one.
foreach(command_test orphan_command load_data_retry)
  add_test(NAME myloader_${command_test}
    COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_myloader_${command_test}.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
  set_tests_properties(myloader_${command_test} PROPERTIES TIMEOUT 180)
endforeach()
# One test per option of issue #1192, each failing if its option stops working.
# They share test/option_test_lib.sh. They need a MySQL-compatible server and
# are skipped without one, or without the feature they test.
foreach(option_test omit_from_file build_empty_files no_check_generated_fields
                    all_tablespaces merge order_by_primary)
  add_test(NAME option_${option_test}
    COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_option_${option_test}.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
endforeach()
# myloader keeps CHECK constraints in the CREATE TABLE and only adds the
# FOREIGN KEY constraints after the data load (#2326). Needs a MySQL-compatible
# server with CHECK constraints; skipped without one.
add_test(NAME myloader_check_constraint_split
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_myloader_check_constraint_split.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
# The values of invisible columns, which SELECT * does not return, are dumped
# and restored, except with --skip-invisible-columns. Needs a MySQL-compatible
# server with invisible columns; skipped without one.
add_test(NAME invisible_columns
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_invisible_columns.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
# Triggers, routines and events keep the SQL_MODE they were created with, and
# events their TIME_ZONE. Needs a MySQL-compatible server with stored
# procedures; skipped without one.
add_test(NAME object_sql_mode
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_object_sql_mode.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
# The rows are read in the character set that the data files declare, also with
# the utf8mb4 of the installed config file. Needs a MySQL-compatible server;
# skipped without one.
add_test(NAME row_character_set
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_row_character_set.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
# Dates like 2020-00-00 are not replaced with 0000-00-00 by the SQL_MODE of the
# backup. Needs a MySQL-compatible server and the privilege to
# set the global SQL_MODE; skipped without a server.
add_test(NAME zero_dates
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_zero_dates.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
# --all-tablespaces writes the FILE_BLOCK_SIZE of compressed tablespaces only,
# and the ENCRYPTION of encrypted ones, so the tables restore into them (#2461).
# Needs a MySQL server with general tablespaces; skipped without one.
add_test(NAME all_tablespaces_restore
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_all_tablespaces_restore.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)

# myloader --mysqldump --stream restores a dump taken by mysqldump with its
# default options (issues #1859, #1291). Needs a MySQL-compatible server and
# mysqldump; skipped without them.
add_test(NAME myloader_mysqldump_stream
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_myloader_mysqldump_stream.sh $<TARGET_FILE:myloader>)

# --pmm-path writes the PMM metrics file during a dump, in the text exposition
# format, and updates it (issue #2025). No PMM server needed. Needs a
# MySQL-compatible server; skipped without one.
add_test(NAME pmm_metrics
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_pmm_metrics.sh $<TARGET_FILE:mydumper>)
# --daemon takes complete snapshots and stops cleanly on SIGTERM (issue #2025).
# It lasts minutes, so it is labelled "slow" and skipped unless asked for:
#   MYDUMPER_SLOW_TESTS=1 ctest -L slow --output-on-failure
# Needs a MySQL-compatible server; skipped without one.
add_test(NAME daemon_mode
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_daemon_mode.sh $<TARGET_FILE:mydumper>)
# SKIP_RETURN_CODE needs CMake 3.9; before it a skip must exit 0.
IF(CMAKE_VERSION VERSION_LESS 3.9)
  set_tests_properties(daemon_mode PROPERTIES
    LABELS slow
    ENVIRONMENT "DAEMON_TEST_UNDER_CTEST=1;DAEMON_TEST_SKIP_CODE=0"
    TIMEOUT 600)
ELSE()
  set_tests_properties(daemon_mode PROPERTIES
    LABELS slow
    ENVIRONMENT "DAEMON_TEST_UNDER_CTEST=1;DAEMON_TEST_SKIP_CODE=77"
    SKIP_RETURN_CODE 77
    TIMEOUT 600)
ENDIF()

add_test(NAME string_pk_chunk_validation
  COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_string_pk_chunk_validation.sh $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader>)
# Unit test: myloader --stream buffer carry-over (issue #1687)
# Links the real process_stream() and drives it over hand-built streams.
# Needs GLib, and the MySQL headers to
# compile myloader_stream.c -- it calls nothing from the client library, so
# there is no server and no libmysqlclient at run time.
add_executable(test_stream_carryover test/unit/test_stream_carryover.c src/myloader/myloader_stream.c src/myloader/myloader_mysqldump.c)
target_link_libraries(test_stream_carryover ${GLIB2_LIBRARIES} ${GTHREAD2_LIBRARIES})
add_test(NAME stream_carryover COMMAND test_stream_carryover)
# Unit test: the split of SQL dumps of mysqldump, mariadb-dump and mysqlpump
# into the files of mydumper by myloader --mysqldump --stream (issues #1859,
# #1291). Links the real process_mysqldump_stream(); no server.
add_executable(test_mysqldump_stream test/unit/test_mysqldump_stream.c src/myloader/myloader_mysqldump.c)
target_link_libraries(test_mysqldump_stream ${GLIB2_LIBRARIES} ${GTHREAD2_LIBRARIES})
add_test(NAME mysqldump_stream_split COMMAND test_mysqldump_stream)

# Lock-discipline checker (test/glibguard): an LD_PRELOAD library that reports
# misuse of GLib mutexes, which ThreadSanitizer and Helgrind cannot see because
# GLib uses raw futexes. The self-test commits one deliberate error per run and
# checks each is reported. Linux-only; skipped elsewhere.
IF(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  add_library(glibguard SHARED test/glibguard/glibguard.c)
  target_include_directories(glibguard PRIVATE ${GLIB2_INCLUDE_DIR})
  target_link_libraries(glibguard ${GLIB2_LIBRARIES} ${CMAKE_DL_LIBS})
  add_executable(test_glibguard test/glibguard/test_glibguard.c)
  target_include_directories(test_glibguard PRIVATE ${GLIB2_INCLUDE_DIR})
  target_link_libraries(test_glibguard ${GLIB2_LIBRARIES})
  # Issue #2413: string columns reported with NUM_FLAG are written unquoted.
  # fake_num_flag is an LD_PRELOAD library that sets NUM_FLAG on string
  # columns, as MariaDB's mysqlclient-compat library does. It is not linked
  # to the client library: it uses the one mydumper loads.
  add_library(fake_num_flag SHARED test/fake_num_flag/fake_num_flag.c)
  target_link_libraries(fake_num_flag ${CMAKE_DL_LIBS})
  add_test(NAME num_flag_quoting
      COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_num_flag_quoting.sh
              $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader> $<TARGET_FILE:fake_num_flag>)
  # Issue #2479: --ignore-set of mydumper and myloader. capture_queries is an
  # LD_PRELOAD library that writes the statements they send to a file.
  add_library(capture_queries SHARED test/capture_queries/capture_queries.c)
  target_link_libraries(capture_queries ${CMAKE_DL_LIBS} -pthread)
  add_test(NAME ignore_set
      COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_ignore_set.sh
              $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader> $<TARGET_FILE:capture_queries> ${CMAKE_SOURCE_DIR}/mydumper.cnf)
  # Issue #2469: --skip-indexes and --skip-constraints with types and names,
  # checked on the statements that capture_queries captures, and on the dump
  # of mydumper. Needs a MySQL-compatible server with CHECK constraints;
  # skipped without one.
  add_test(NAME skip_indexes_constraints
      COMMAND bash ${CMAKE_SOURCE_DIR}/test/test_skip_indexes_constraints.sh
              $<TARGET_FILE:mydumper> $<TARGET_FILE:myloader> $<TARGET_FILE:capture_queries>)
  add_test(NAME glibguard_selftest
      COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/test/glibguard/run_selftest.sh
              $<TARGET_FILE:glibguard> $<TARGET_FILE:test_glibguard>)
ENDIF()

IF(RUN_CPPCHECK)
  include(CppcheckTargets)
  add_cppcheck(mydumper)
  add_cppcheck(myloader)
ENDIF(RUN_CPPCHECK)

# --- clang-format targets ---------------------------------------------------
# CI (.github/workflows/clang-pr.yml) checks src/ with clang-format 22 via
# jidicula/clang-format-action. These targets reproduce that check locally
# ("make clang-format-check") and can auto-fix ("make clang-format").
# Override the binary with -DCLANG_FORMAT_EXECUTABLE=/path/to/clang-format-22
# if your default clang-format isn't version 22.
find_program(CLANG_FORMAT_EXECUTABLE
  NAMES clang-format-22 clang-format
  DOC "clang-format binary used by the clang-format-check/clang-format targets")

IF(CLANG_FORMAT_EXECUTABLE)
  file(GLOB_RECURSE CLANG_FORMAT_SOURCES
    "${mydumper_SOURCE_DIR}/src/*.c"
    "${mydumper_SOURCE_DIR}/src/*.h")
  # src/config.h is generated by the CONFIGURE_FILE() call above, not
  # version-controlled, and CI's clang-format check (which runs on a plain
  # checkout, without configuring the build) never sees it either.
  list(REMOVE_ITEM CLANG_FORMAT_SOURCES "${mydumper_SOURCE_DIR}/src/config.h")

  execute_process(
    COMMAND ${CLANG_FORMAT_EXECUTABLE} --version
    OUTPUT_VARIABLE CLANG_FORMAT_VERSION_OUTPUT
    OUTPUT_STRIP_TRAILING_WHITESPACE)
  IF(NOT CLANG_FORMAT_VERSION_OUTPUT MATCHES "version 22\\.")
    MESSAGE(WARNING "clang-format-check/clang-format will use ${CLANG_FORMAT_EXECUTABLE} "
      "(${CLANG_FORMAT_VERSION_OUTPUT}), but CI checks with clang-format 22 and other "
      "versions can format differently. Pass -DCLANG_FORMAT_EXECUTABLE=/path/to/clang-format-22 "
      "to match CI exactly.")
  ENDIF()

  add_custom_target(clang-format-check
    COMMAND ${CLANG_FORMAT_EXECUTABLE} --dry-run --Werror -style=file ${CLANG_FORMAT_SOURCES}
    WORKING_DIRECTORY ${mydumper_SOURCE_DIR}
    COMMENT "Checking src/ formatting with ${CLANG_FORMAT_EXECUTABLE} (matches CI)"
    VERBATIM)

  add_custom_target(clang-format
    COMMAND ${CLANG_FORMAT_EXECUTABLE} -i -style=file ${CLANG_FORMAT_SOURCES}
    WORKING_DIRECTORY ${mydumper_SOURCE_DIR}
    COMMENT "Reformatting src/ with ${CLANG_FORMAT_EXECUTABLE}"
    VERBATIM)
ELSE()
  MESSAGE(STATUS "clang-format not found; clang-format-check/clang-format targets unavailable")
ENDIF()

set(CIRCLECI_CONFIG_FILE "config.yml")

IF(WITH_CIRCLECI)
  add_custom_target( circleci_config_file_build ALL
    COMMAND ${mydumper_BINARY_DIR}/.circleci/circleci_config_builder.sh ${CIRCLECI_EXTRA_CONFIG} > ${mydumper_BINARY_DIR}/.circleci/${CIRCLECI_CONFIG_FILE}
    COMMENT "Creating ${CIRCLECI_CONFIG_FILE}"
  )
ENDIF(WITH_CIRCLECI)

MESSAGE(STATUS "------------------------------------------------")
MESSAGE(STATUS "MYSQL_CONFIG = ${MYSQL_CONFIG}")
MESSAGE(STATUS "CMAKE_INSTALL_PREFIX = ${CMAKE_INSTALL_PREFIX}")
MESSAGE(STATUS "BUILD_DOCS = ${BUILD_DOCS}")
MESSAGE(STATUS "WITH_SSL = ${WITH_SSL}")
MESSAGE(STATUS "RUN_CPPCHECK = ${RUN_CPPCHECK}")
MESSAGE(STATUS "CLANG_FORMAT_EXECUTABLE = ${CLANG_FORMAT_EXECUTABLE}")
MESSAGE(STATUS "WITH_ASAN = ${WITH_ASAN}")
MESSAGE(STATUS "WITH_TSAN = ${WITH_TSAN}")
MESSAGE(STATUS "WITH_CIRCLECI = ${WITH_CIRCLECI}")
MESSAGE(STATUS "Change a values with: cmake -D<Variable>=<Value>")
MESSAGE(STATUS "------------------------------------------------")
MESSAGE(STATUS)


#get_cmake_property(_variableNames VARIABLES)
#list (SORT _variableNames)
#foreach (_variableName ${_variableNames})
#    message(STATUS "${_variableName}=${${_variableName}}")
#endforeach()
