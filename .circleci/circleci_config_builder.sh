#!/bin/bash

# TODO: make ASAN counterpart of builders

# Server command for CI: binlog on, like most production servers.
# TiDB has no such options and keeps plain mysqld through its _5 entry.
db_server_command="[mysqld, --log-bin=mysql-bin, --server-id=1]"
replica_db_server_command="[mysqld, --log-bin=mysql-bin, --server-id=2, --port=3307]"

declare -A all_vendors
vendor=mysql80
all_vendors[${vendor}_0]="$vendor"
all_vendors[${vendor}_9]="mysql:8.0"
all_vendors[${vendor}_1]="mysql:8.0"
all_vendors[${vendor}_3]="mysqlclient"
all_vendors[${vendor}_4]="mysqlclient"
all_vendors[${vendor}_7]="mysql*8.0*"
all_vendors[${vendor}_8]="MySQL 8[.]0[.]"

vendor=mysql84
all_vendors[${vendor}_0]="$vendor"
all_vendors[${vendor}_9]="mysql:8.4"
all_vendors[${vendor}_1]="mysql:8.4"
all_vendors[${vendor}_3]="mysqlclient"
all_vendors[${vendor}_4]="mysqlclient"
all_vendors[${vendor}_7]="mysql*8.4*"
all_vendors[${vendor}_8]="MySQL 8[.]4[.]"

vendor=mysql97
all_vendors[${vendor}_0]="$vendor"
all_vendors[${vendor}_9]="mysql:9.7"
all_vendors[${vendor}_1]="mysql:9.7"
all_vendors[${vendor}_3]="mysqlclient"
all_vendors[${vendor}_4]="mysqlclient"
all_vendors[${vendor}_7]="mysql*9*7*"
all_vendors[${vendor}_8]="MySQL 9[.]7[.]"

# Innovation track: the repository, the client library and the docker image
# always follow the newest Innovation release, only _9 names a version.
vendor=mysql_innovation
all_vendors[${vendor}_0]="$vendor"
all_vendors[${vendor}_9]="mysql:26.10"
all_vendors[${vendor}_1]="mysql:innovation"
all_vendors[${vendor}_3]="mysqlclient"
all_vendors[${vendor}_4]="mysqlclient"
all_vendors[${vendor}_7]="mysql-innovation-community"
all_vendors[${vendor}_8]="MySQL [0-9]{2}[.][0-9]+[.]"
all_vendors[${vendor}_10]="mysql97"

vendor=percona57
all_vendors[${vendor}_0]="$vendor"
all_vendors[${vendor}_9]="percona:5.7"
all_vendors[${vendor}_1]="percona:5.7"
all_vendors[${vendor}_3]="perconaserverclient"
all_vendors[${vendor}_4]="perconaserverclient"
all_vendors[${vendor}_8]="(MySQL|Percona) 5[.]7[.]"

vendor=percona80
all_vendors[${vendor}_0]="$vendor"
all_vendors[${vendor}_9]="percona:8.0"
all_vendors[${vendor}_1]="percona:8"
all_vendors[${vendor}_3]="perconaserverclient"
all_vendors[${vendor}_4]="perconaserverclient"
all_vendors[${vendor}_8]="(MySQL|Percona) 8[.]0[.]"

vendor=percona84
all_vendors[${vendor}_0]="$vendor"
all_vendors[${vendor}_9]="percona:8.4"
all_vendors[${vendor}_1]="percona/percona-server:8.4"
all_vendors[${vendor}_3]="perconaserverclient"
all_vendors[${vendor}_4]="perconaserverclient"
all_vendors[${vendor}_8]="(MySQL|Percona) 8[.]4[.]"

vendor=percona97
all_vendors[${vendor}_0]="$vendor"
all_vendors[${vendor}_9]="percona:9.7"
all_vendors[${vendor}_1]="percona/percona-server:9.7"
all_vendors[${vendor}_2]="ps-97-lts"
all_vendors[${vendor}_3]="perconaserverclient"
all_vendors[${vendor}_4]="perconaserverclient"
all_vendors[${vendor}_8]="(MySQL|Percona) 9[.]7[.]"

vendor=mariadb1006
all_vendors[${vendor}_0]="$vendor"
all_vendors[${vendor}_9]="mariadb:10.6"
all_vendors[${vendor}_1]="mariadb:10.6"
all_vendors[${vendor}_2]="mariadb-10.6"
all_vendors[${vendor}_3]="mariadb"
all_vendors[${vendor}_4]="mariadbclient"
all_vendors[${vendor}_8]="MariaDB 10[.]6[.]"

vendor=mariadb1011
all_vendors[${vendor}_0]="$vendor"
all_vendors[${vendor}_9]="mariadb:10.11"
all_vendors[${vendor}_1]="mariadb:10.11"
all_vendors[${vendor}_2]="mariadb-10.11"
all_vendors[${vendor}_3]="mariadb"
all_vendors[${vendor}_4]="mariadbclient"
all_vendors[${vendor}_8]="MariaDB 10[.]11[.]"

vendor=mariadb1104
all_vendors[${vendor}_0]="$vendor"
all_vendors[${vendor}_9]="mariadb:11.4"
all_vendors[${vendor}_1]="mariadb:11.4"
all_vendors[${vendor}_2]="mariadb-11.4"
all_vendors[${vendor}_3]="mariadb"
all_vendors[${vendor}_4]="mariadbclient"
all_vendors[${vendor}_8]="MariaDB 11[.]4[.]"

vendor=mariadb1108
all_vendors[${vendor}_0]="$vendor"
all_vendors[${vendor}_9]="mariadb:11.8"
all_vendors[${vendor}_1]="mariadb:11.8"
all_vendors[${vendor}_2]="mariadb-11.8"
all_vendors[${vendor}_3]="mariadb"
all_vendors[${vendor}_4]="mariadbclient"
all_vendors[${vendor}_8]="MariaDB 11[.]8[.]"

vendor=mariadb1203
all_vendors[${vendor}_0]="$vendor"
all_vendors[${vendor}_9]="mariadb:12.3"
all_vendors[${vendor}_1]="mariadb:12.3"
all_vendors[${vendor}_2]="mariadb-12.3"
all_vendors[${vendor}_3]="mariadb"
all_vendors[${vendor}_4]="mariadbclient"
all_vendors[${vendor}_8]="MariaDB 12[.]3[.]"

# Rolling track: the repository (13.rolling) and the docker image tag follow
# the newest 13.x release; only _9 names a version.
vendor=mariadb_rolling
all_vendors[${vendor}_0]="$vendor"
all_vendors[${vendor}_9]="mariadb:13.1"
all_vendors[${vendor}_1]="mariadb:13"
all_vendors[${vendor}_2]="mariadb-13.rolling"
all_vendors[${vendor}_3]="mariadb"
all_vendors[${vendor}_4]="mariadbclient"
all_vendors[${vendor}_8]="MariaDB 13[.][0-9]+[.]"

vendor=tidb
all_vendors[${vendor}_0]="$vendor"
all_vendors[${vendor}_9]="tidb:8.5"
all_vendors[${vendor}_1]="pingcap/tidb:v8.5.8"
all_vendors[${vendor}_5]="mysqld"
all_vendors[${vendor}_6]="mysqld"
all_vendors[${vendor}_8]="(MySQL|Percona) 5[.]7[.]"

# ClickHouse: only a target, of --format=CLICKHOUSE dumps imported with
# clickhouse-client (test/test_clickhouse_format.sh). The client runs in the
# builder container, as INSERT ... FROM INFILE reads the dump on the client
# side; it is the single clickhouse binary of the pinned release.
clickhouse_version=26.11.8.18
# root without password, as for the other test servers. The images turn off
# network access for the default user, so the entrypoint creates root instead
# (a CLICKHOUSE_USER other than default: no password, reachable from any host)
clickhouse_user=root
declare -A all_clickhouse
ch=clickhouse
all_clickhouse[${ch}_0]="$ch"
all_clickhouse[${ch}_1]="clickhouse/clickhouse-server:${clickhouse_version}"
all_clickhouse[${ch}_2]=9000
all_clickhouse[${ch}_4]=9004
# Latest track: catches issues with the next ClickHouse release early. It runs
# next to the pinned server, so every port it opens by default is moved.
ch=clickhouse_latest
all_clickhouse[${ch}_0]="$ch"
all_clickhouse[${ch}_1]="clickhouse/clickhouse-server:latest"
all_clickhouse[${ch}_2]=9100
all_clickhouse[${ch}_3]="[--, --tcp_port=9100, --http_port=8223, --mysql_port=9104, --postgresql_port=9105, --interserver_http_port=9109]"
all_clickhouse[${ch}_4]=9104

#_0: name
#_1: docker image
#_2: native protocol port
#_3: server command, when the image default can not be used
#_4: MySQL protocol port, where mydumper dumps from and myloader restores into

# Test executors (<os>_<vendor>) that also have the pinned ClickHouse server,
# so ctest runs the clickhouse_format test instead of skipping it. MariaDB
# 10.10+ is needed for its UUID, INET4 and INET6 table.
clickhouse_test_executors=( noble_mysql84 noble_mariadb1108 )

# clickhouse_container <ch>: the docker image entry of a ClickHouse server
# Idle, ClickHouse keeps about 10 system log tables writing and merging in the
# background, and its caches may each grow to a share of the host memory. In
# the all-databases job that memory is missing to the other servers (TiDB was
# killed), so the logs are removed and the caches made small: the tests only
# need the server to import and read a few rows.
clickhouse_low_memory_config="<clickhouse>
  <aggregated_zookeeper_log remove=\"1\"/>
  <asynchronous_insert_log remove=\"1\"/>
  <asynchronous_metric_log remove=\"1\"/>
  <background_schedule_pool_log remove=\"1\"/>
  <backup_log remove=\"1\"/>
  <blob_storage_log remove=\"1\"/>
  <crash_log remove=\"1\"/>
  <delta_lake_metadata_log remove=\"1\"/>
  <error_log remove=\"1\"/>
  <iceberg_metadata_log remove=\"1\"/>
  <instrumentation_trace_log remove=\"1\"/>
  <metric_log remove=\"1\"/>
  <opentelemetry_span_log remove=\"1\"/>
  <part_log remove=\"1\"/>
  <processors_profile_log remove=\"1\"/>
  <query_log remove=\"1\"/>
  <query_metric_log remove=\"1\"/>
  <query_thread_log remove=\"1\"/>
  <query_views_log remove=\"1\"/>
  <session_log remove=\"1\"/>
  <text_log remove=\"1\"/>
  <trace_log remove=\"1\"/>
  <zookeeper_connection_log remove=\"1\"/>
  <zookeeper_log remove=\"1\"/>
  <mark_cache_size>67108864</mark_cache_size>
  <index_mark_cache_size>16777216</index_mark_cache_size>
  <primary_index_cache_size>16777216</primary_index_cache_size>
  <uncompressed_cache_size>0</uncompressed_cache_size>
  <query_condition_cache_size>16777216</query_condition_cache_size>
</clickhouse>"
clickhouse_low_memory_file=/etc/clickhouse-server/config.d/mydumper_ci_low_memory.xml

# clickhouse_container <ch>: the docker image entry of a ClickHouse server.
# As for the keyring of the MySQL servers, the command writes the low-memory
# configuration as root and starts the image entrypoint again, which then
# creates the user and starts the server with the server options (_3).
clickhouse_container() {
    echo "    - image: ${all_clickhouse[${1}_1]}
      command:
      - bash
      - -c
      - |"
    # No heredoc: CircleCI 2.1 reads '<<' as the start of a parameter tag.
    # The configuration has no single quote, so it fits in a quoted echo.
    echo "'${clickhouse_low_memory_config}' > ${clickhouse_low_memory_file}" | sed '1s/^/echo /; s/^/        /'
    echo "        exec /entrypoint.sh \"\$@\"
      - bash"
    if [ -n "${all_clickhouse[${1}_3]}" ]
    then
        args="${all_clickhouse[${1}_3]#[}"
        args="${args%]}"
        echo "${args}" | sed 's/, /\n/g' | sed 's/^/      - /'
    fi
    echo "      environment:
        CLICKHOUSE_USER: ${clickhouse_user}"
}

# clickhouse_client_env: builder environment to reach the ClickHouse servers
clickhouse_client_env() {
    echo "        CLICKHOUSE_HOST: 127.0.0.1
        CLICKHOUSE_USER: ${clickhouse_user}"
}

# clickhouse_test_executor <os> <vendor> <part>: in the executors of
# clickhouse_test_executors, the builder environment (part env) or the
# ClickHouse container (part container); nothing in the others
clickhouse_test_executor() {
    [[ " ${clickhouse_test_executors[*]} " == *" ${1}_${2} "* ]] || return 0
    case $3 in
      env)
        echo
        clickhouse_client_env
        echo "        CLICKHOUSE_PORT: ${all_clickhouse[clickhouse_2]}
        CLICKHOUSE_TEST_REQUIRE_DB: 1" ;;
      container)
        echo
        clickhouse_container clickhouse ;;
    esac
}

vendor=debian_default
all_vendors[${vendor}_0]="$vendor"
all_vendors[${vendor}_1]="mysql:8.4"
all_vendors[${vendor}_3]="mariadb"
all_vendors[${vendor}_4]="mariadbclient"
all_vendors[${vendor}_8]="(MySQL|MariaDB) [0-9]"

vendor=ubuntu_default
all_vendors[${vendor}_0]="$vendor"
all_vendors[${vendor}_1]="mysql:8.4"
all_vendors[${vendor}_3]="mysqlclient"
all_vendors[${vendor}_4]="mysqlclient"
all_vendors[${vendor}_8]="MySQL [0-9]"

# MariaDB images from 11.x on no longer ship the mysqld alias, only mariadbd,
# which every supported MariaDB image (>= 10.5) has
for vendor in mariadb1006 mariadb1011 mariadb1104 mariadb1108 mariadb1203 mariadb_rolling
do
    all_vendors[${vendor}_5]="${db_server_command/mysqld/mariadbd}"
    all_vendors[${vendor}_6]="${replica_db_server_command/mysqld/mariadbd}"
done

#_0: name
#_1: docker image
#_2: repository given to mariadb_repo_setup (MariaDB) or percona-release (Percona)
#_3: variable found in CMAKE, like: -DMYSQL_LIBRARIES_${all_vendors[${vendor}_3]}
#_4: static library name, like: lib${all_vendors[${vendor}_4]}.a
#_5: server command, when it differs from db_server_command
#_6: replica server command, when it differs from db_server_command
#_7: repository regex for yum-config-manager used on EL
#_8: regex expected after "built against " in mydumper/myloader --version
#_9: vendor:version for test_mydumper.sh --source-db/--target-db
#_10: MySQL release rpm used on EL (<_10>-community-release-<os>.rpm), when it differs from _0

list_mysql_version=( "mysql80" "mysql84" "mysql97" "mysql_innovation" "debian_default" "ubuntu_default")
list_percona_version=( "percona57" "percona80" "percona84" "percona97")
list_mariadb_version=( "mariadb1011" "mariadb1006" "mariadb1104" "mariadb1108" "mariadb1203" "mariadb_rolling")
list_all_vendors=( "${list_mysql_version[@]}" "${list_percona_version[@]}" "${list_mariadb_version[@]}" )
list_arch=( "arm" "amd" )
# list_arch=( "amd" )
declare -A all_arch
arch=arm
all_arch[${arch}_resource_class]="arm.medium"
all_arch[${arch}_rpm]="aarch64"
all_arch[${arch}_deb]="arm64"

arch=amd
all_arch[${arch}_resource_class]="large"
all_arch[${arch}_rpm]="x86_64"
all_arch[${arch}_deb]="amd64"

declare -A all_os
os=bionic
all_os[${os}_0]="bionic"
all_os[${os}_1]="cimg/base:current-18.04"
all_os[${os}_2]="percona-release_latest.bionic_all.deb"
all_os[${os}_3]="false"
all_os[${os}_4]="percona57 percona80"

os=focal
all_os[${os}_0]="focal"
all_os[${os}_1]="cimg/base:stable-20.04"
all_os[${os}_2]="percona-release_latest.focal_all.deb"
all_os[${os}_3]="true"
all_os[${os}_4]="mysql80 ubuntu_default percona57 percona80"

os=jammy
all_os[${os}_0]="jammy"
all_os[${os}_1]="cimg/base:current-22.04"
all_os[${os}_2]="percona-release_latest.jammy_all.deb"
all_os[${os}_3]="true"
all_os[${os}_4]="percona57 percona80 mysql84 mysql97 ubuntu_default mariadb1011 mariadb1006"

os=noble
all_os[${os}_0]="noble"
all_os[${os}_1]="cimg/base:current-24.04"
all_os[${os}_2]="percona-release_latest.noble_all.deb"
all_os[${os}_3]="true"
all_os[${os}_4]="mysql80 mysql84 mysql_innovation ubuntu_default percona80 percona84 percona97 mariadb1011 mariadb1104 mariadb1108 mariadb1203 mariadb_rolling"

os=resolute
all_os[${os}_0]="resolute"
all_os[${os}_1]="cimg/base:current-26.04"
all_os[${os}_2]="percona-release_latest.resolute_all.deb"
all_os[${os}_3]="true"
all_os[${os}_4]="percona84 percona97 mysql97 mysql_innovation ubuntu_default mariadb1108 mariadb1203 mariadb_rolling"

os=el7
all_os[${os}_0]="el7"
all_os[${os}_1]="centos:7"

all_os[${os}_3]="true"
all_os[${os}_4]="mysql84 percona57 percona80"

os=el8
all_os[${os}_0]="el8"
all_os[${os}_1]="almalinux:8"

all_os[${os}_3]="true"
all_os[${os}_4]="mysql84 mysql_innovation percona57 percona80 percona84 percona97 mariadb1011 mariadb1006 mariadb1104 mariadb1108 mariadb1203 mariadb_rolling"

os=el9
all_os[${os}_0]="el9"
all_os[${os}_1]="almalinux:9"

all_os[${os}_3]="true"
all_os[${os}_4]="percona57 percona80 percona97 mysql84 mysql97 mysql_innovation mariadb1011 mariadb1006 mariadb1104 mariadb1108 mariadb1203 mariadb_rolling"

os=el10
all_os[${os}_0]="el10"
all_os[${os}_1]="almalinux:10"

all_os[${os}_3]="true"
all_os[${os}_4]="percona80 percona97 mysql84 mysql97 mysql_innovation mariadb1011 mariadb1104 mariadb1108 mariadb1203 mariadb_rolling"

os=bullseye
all_os[${os}_0]="bullseye"
all_os[${os}_1]="debian:bullseye"
all_os[${os}_2]="percona-release_latest.bullseye_all.deb"
all_os[${os}_3]="true"
all_os[${os}_4]="percona57 percona80 mariadb1006"

os=bookworm
all_os[${os}_0]="bookworm"
all_os[${os}_1]="debian:bookworm"
all_os[${os}_2]="percona-release_latest.bookworm_all.deb"
all_os[${os}_3]="true"
all_os[${os}_4]="percona57 percona80 mysql84 debian_default mariadb1011"

os=trixie
all_os[${os}_0]="trixie"
all_os[${os}_1]="debian:trixie"
all_os[${os}_2]="percona-release_latest.trixie_all.deb"
all_os[${os}_3]="true"
all_os[${os}_4]="debian_default percona84 percona97 mysql_innovation mariadb1108 mariadb1203 mariadb_rolling"

# os=
# all_os[${os}_0]=""
# all_os[${os}_1]=""
list_el_os=("el7" "el8" "el9" "el10")
list_el_os_without_el=( "7" "8" "9" "10")
list_ubuntu_os=("bionic" "focal" "jammy" "noble" "resolute")
list_debian_os=("bullseye" "bookworm" "trixie")
list_all_os=("bionic" "focal" "jammy" "noble" "resolute" "el7" "el8" "el9" "el10" "bullseye" "bookworm" "trixie")

build_man_os="jammy_mysql80_amd64"

list_build=(
  "bionic_percona80_amd64"   
  "focal_mysql80_amd64"   # "focal_mariadb1011_arm64"
  "jammy_mysql80_amd64"   # "jammy_mariadb1011_arm64"
  "noble_mysql84_amd64"         "noble_ubuntu_default_arm64"
  "resolute_mysql84_amd64"      "resolute_mysql84_arm64"
  "el7_percona57_x86_64" 
  "el8_mysql84_x86_64"          "el8_mysql84_aarch64"
  "el9_mysql84_x86_64"          "el9_mysql84_aarch64"
  "el10_mysql84_x86_64"         "el10_mysql84_aarch64"
  "bullseye_percona57_amd64"
  "bookworm_mysql84_amd64"      "bookworm_mariadb1011_arm64"
  "trixie_mysql84_amd64" "trixie_debian_default_arm64"
)

#   "noble_percona57"    "noble_percona80"    "noble_mariadb1011"    "noble_mariadb1006"
list_compile=(
  "bionic_percona57"   "bionic_percona80"
  "focal_percona57"    "focal_percona80"    #"focal_mariadb1011"    "focal_mariadb1006"
# jammy_percona57 and the noble versions are in the tests list
#                                                                                          "noble_mysql84" This is already on the list of test
                                                                                                                                 "noble_ubuntu_default"
                                                                                                             "resolute_mysql97"  "resolute_ubuntu_default"
  "el7_percona57"      "el7_percona80"                                                    "el7_mysql84"
  "el8_percona57"      "el8_percona80"      "el8_mariadb1011"      "el8_mariadb1006"      "el8_mysql84"
                       "el9_percona80"      "el9_mariadb1011"      "el9_mariadb1006"      "el9_mysql84"      "el9_mysql97"
                                            "el10_mariadb1011"                            "el10_mysql84"     "el10_mysql97"
  "bullseye_percona57" "bullseye_percona80" "bullseye_mariadb1011" "bullseye_mariadb1006"
  "bookworm_percona57" "bookworm_percona80" "bookworm_mariadb1011"                        "bookworm_mysql84"
                                            "trixie_percona84"                                                                   "trixie_debian_default"

)

# Tests run on noble, except Percona 5.7, which has no noble packages
list_test=(
  "jammy_percona57"
  "noble_percona80"   "noble_percona84"   "noble_percona97"
  "noble_mysql84"     "noble_mysql_innovation"
  "noble_mariadb1011" "noble_mariadb1104" "noble_mariadb1108" "noble_mariadb1203" "noble_mariadb_rolling"
)

echo "---
version: 2.1

orbs:
  capture-tag: rvla/capture-tag@0.0.2

executors:"

# EXECUTORS

## BUILDER EXECUTORS: only the builder image, used for building packages
for os in ${list_all_os[@]}
do
    echo "
  ${all_os[${os}_0]}:
    docker:
    - image: mydumper/mydumper-builder-${all_os[${os}_0]}
    working_directory: /tmp/src/mydumper"
done

## TEST EXECUTORS: builder image + primary and replica database images,
## used by compile_and_test_mydumper_in_* jobs
for os in ${list_all_os[@]}
do
    for vendor in ${list_mariadb_version[@]} ${list_percona_version[@]} tidb
    do
        echo "
  ${all_os[${os}_0]}_${all_vendors[${vendor}_0]}:
    docker:
    - image: mydumper/mydumper-builder-${all_os[${os}_0]}
      environment:
        MYSQL_HOST: 127.0.0.1
        MYSQL_DB: mate
        MYSQL_USER: root
        MYSQL_ALLOW_EMPTY_PASSWORD: true
        MYSQL_PASSWORD: \"\"$(clickhouse_test_executor ${os} ${vendor} env)
    - image: ${all_vendors[${vendor}_1]}
      command: ${all_vendors[${vendor}_5]:-${db_server_command}}
      environment:
        MYSQL_USER: root
        MYSQL_ALLOW_EMPTY_PASSWORD: true
    - image: ${all_vendors[${vendor}_1]}
      command: ${all_vendors[${vendor}_6]:-${replica_db_server_command}}
      environment:
        MYSQL_USER: root
        MYSQL_ALLOW_EMPTY_PASSWORD: true$(clickhouse_test_executor ${os} ${vendor} container)
    working_directory: /tmp/src/mydumper"
    done

    for vendor in ${list_mysql_version[@]}
    do
        echo "
  ${all_os[${os}_0]}_${all_vendors[${vendor}_0]}:
    docker:
    - image: mydumper/mydumper-builder-${all_os[${os}_0]}
      environment:
        MYSQL_HOST: 127.0.0.1
        MYSQL_DB: mate
        MYSQL_ALLOW_EMPTY_PASSWORD: true$(clickhouse_test_executor ${os} ${vendor} env)
    - image: ${all_vendors[${vendor}_1]}
      command: ${all_vendors[${vendor}_5]:-${db_server_command}}
      environment:
        MYSQL_ALLOW_EMPTY_PASSWORD: true
    - image: ${all_vendors[${vendor}_1]}
      command: ${all_vendors[${vendor}_6]:-${replica_db_server_command}}
      environment:
        MYSQL_ALLOW_EMPTY_PASSWORD: true$(clickhouse_test_executor ${os} ${vendor} container)
    working_directory: /tmp/src/mydumper"
    done
done

## ALL DATABASES EXECUTOR: resolute builder + one server per database image,
## each one listening on its own port (MYSQL_PORT_<vendor> in the builder)
all_databases_os=resolute
# One server per version: Percona is a drop-in of MySQL, so Percona is used
# for 5.7, 8.0 and 8.4 and MySQL for 9.7 and the Innovation track.
# Each family is listed from the oldest to the newest version, as the
# migration steps below rely on this order.
all_databases_vendors=( percona57 percona80 percona84 mysql97 mysql_innovation tidb mariadb1006 mariadb1011 mariadb1104 mariadb1108 mariadb1203 mariadb_rolling )
# Innovation and rolling releases are only restore targets, to catch issues
# with the next LTS early; nobody is expected to migrate away from them. They
# are only restored into themselves.
all_databases_target_only=( mysql_innovation mariadb_rolling )
all_databases_first_port=3310
all_databases_client=mysql84
# Server with the original sakila of the ClickHouse into ClickHouse step
all_databases_clickhouse_original=percona84
# ClickHouse servers, targets of --format=CLICKHOUSE dumps from every server
# that is a migration source (CLICKHOUSE_PORT_<name> in the builder), and
# sources of the migrations into every server and into themselves.
# clickhouse_latest is left out: with a second ClickHouse server the job ran
# out of memory and the TiDB container was killed.
all_databases_clickhouse=( clickhouse )
# tidb_server_memory_limit for TiDB in this job (see the "Limit TiDB memory" step)
all_databases_tidb_memory_limit=2GB

port=${all_databases_first_port}
echo "
  ${all_databases_os}_all_databases:
    docker:
    - image: mydumper/mydumper-builder-${all_databases_os}
      environment:
        MYSQL_HOST: 127.0.0.1
        MYSQL_DB: mate
        MYSQL_USER: root
        MYSQL_ALLOW_EMPTY_PASSWORD: true
        MYSQL_PASSWORD: \"\""
for vendor in ${all_databases_vendors[@]}
do
    echo "        MYSQL_PORT_${all_vendors[${vendor}_0]}: ${port}"
    port=$(( port + 1 ))
done
clickhouse_client_env
for ch in ${all_databases_clickhouse[@]}
do
    echo "        CLICKHOUSE_PORT_${all_clickhouse[${ch}_0]}: ${all_clickhouse[${ch}_2]}"
done

# Every server of the all_databases executor has a keyring, so tables can be
# encrypted at rest (test_mydumper.sh --encrypt-tables):
#   - percona57, percona80: keyring_file plugin, only server options
#   - mysql97, mysql_innovation, percona84: component_keyring_file, which needs a manifest next
#     to mysqld and a config file in the plugin directory, written as root
#     before the image entrypoint starts
#   - mariadb*: file_key_management plugin, which needs a key file
# The key files are only CI test data.
all_databases_keyring_dir=/var/lib/mysql-keyring

# Shell run as root in the database container before the image entrypoint
all_databases_component_keyring_prepare="set -e
mkdir -p ${all_databases_keyring_dir}
chown mysql:mysql ${all_databases_keyring_dir}
mysqld_bin=\$(readlink -f \"\$(command -v mysqld)\")
component=\$(find /usr -name component_keyring_file.so -not -path '*/debug/*' -print -quit)
[ -n \"\${component}\" ] || { echo component_keyring_file.so not found >&2; exit 1; }
echo '{\"components\": \"file://component_keyring_file\"}' > \"\${mysqld_bin}.my\"
echo '{\"path\": \"${all_databases_keyring_dir}/component_keyring_file\", \"read_only\": false}' > \"\$(dirname \"\${component}\")/component_keyring_file.cnf\"
touch ${all_databases_keyring_dir}/component_keyring_file
chown mysql:mysql ${all_databases_keyring_dir}/component_keyring_file"
all_databases_mariadb_keyring_prepare="set -e
mkdir -p ${all_databases_keyring_dir}
echo '1;5b2a3e3c7c1b4e8f9a0d6c2e4f8a1b3c5d7e9f0a2b4c6d8e0f1a3b5c7d9e1f20' > ${all_databases_keyring_dir}/keys.txt
chown -R mysql:mysql ${all_databases_keyring_dir}
chmod 0400 ${all_databases_keyring_dir}/keys.txt"

port=${all_databases_first_port}
server_id=1
for vendor in ${all_databases_vendors[@]}
do
    # Start from the same server command as the other executors and add the
    # options needed to run every server side by side on 127.0.0.1
    prepare=""
    image_user=""
    case ${vendor} in
      tidb)
        command="[-P, \"${port}\"]" ;;
      *)
        command="${all_vendors[${vendor}_5]:-${db_server_command}}"
        command="${command/--server-id=1/--server-id=${server_id}}"
        command="${command%]}, --port=${port}"
        case ${vendor} in
          mysql*|percona80|percona84) command="${command}, --mysqlx=OFF" ;;
        esac
        case ${vendor} in
          percona57|percona80)
            # /tmp: the mysql user can not create a directory in /var/lib
            command="${command}, --early-plugin-load=keyring_file.so, --keyring-file-data=/tmp/keyring_file" ;;
          mysql97|mysql_innovation)
            command="${command}, --innodb-use-native-aio=0, --innodb-flush-method=fsync"
            prepare="${all_databases_component_keyring_prepare}" ;;
          percona84)
            # The image runs as mysql, which can not write next to mysqld
            prepare="${all_databases_component_keyring_prepare}"
            image_user=root
            command="${command}, --user=mysql" ;;
          mariadb*)
            prepare="${all_databases_mariadb_keyring_prepare}"
            command="${command}, --plugin-load-add=file_key_management, --file-key-management-filename=${all_databases_keyring_dir}/keys.txt" ;;
        esac
        command="${command}]" ;;
    esac
    echo "    - image: ${all_vendors[${vendor}_1]}"
    [ -n "${image_user}" ] && echo "      user: ${image_user}"
    if [ -n "${prepare}" ]
    then
        # bash -c '<prepare>; exec <entrypoint> "$@"' bash mysqld <options>
        # Images run their entrypoint with this command and, as it is not
        # mysqld, they execute it as is; the entrypoint is then started again
        # with the real server command.
        echo "      command:
      - bash
      - -c
      - |"
        echo "${prepare}" | sed 's/^/        /'
        echo "        exec \"\$(command -v docker-entrypoint.sh || echo /docker-entrypoint.sh)\" \"\$@\"
      - bash"
        args="${command#[}"
        args="${args%]}"
        echo "${args}" | sed 's/, /\n/g' | sed 's/^/      - /'
    else
        echo "      command: ${command}"
    fi
    echo "      environment:"
    case ${vendor} in
      mysql*) ;;
      *) echo "        MYSQL_USER: root" ;;
    esac
    [ "${vendor}" = percona84 ] && echo "        PERCONA_TELEMETRY_DISABLE: 1"
    echo "        MYSQL_ALLOW_EMPTY_PASSWORD: true"
    port=$(( port + 1 ))
    server_id=$(( server_id + 1 ))
done
for ch in ${all_databases_clickhouse[@]}
do
    clickhouse_container ${ch}
done
echo "    working_directory: /tmp/src/mydumper"

# COMMANDS


## SPECIFIC PREPARE COMMANDS

cat <<EOF

commands:

  prepare_apt:
    steps:
    - run: echo 'Acquire::Check-Valid-Until "false";' | sudo tee /etc/apt/apt.conf.d/99ignore-valid-until

  prepare_el_mysql80:
    parameters:
      test:
        type: boolean
        default: false
    steps:
    - run: sudo yum install -y libasan gdb screen time mysql-community-libs mysql-community-devel
    - when:
        condition: << parameters.test >>
        steps:
        - run: sudo yum install -y mysql-community-client

  prepare_el_mysql84:
    parameters:
      test:
        type: boolean
        default: false
    steps:
    - run: sudo yum install -y libasan gdb screen time mysql-community-libs mysql-community-devel
    - when:
        condition: << parameters.test >>
        steps:
        - run: sudo yum install -y mysql-community-client

  prepare_el_mysql97:
    parameters:
      test:
        type: boolean
        default: false
    steps:
    - run: sudo yum install -y libasan gdb screen time mysql-community-libs mysql-community-devel
    - when:
        condition: << parameters.test >>
        steps:
        - run: sudo yum install -y mysql-community-client

  prepare_apt_debian_default:
    parameters:
      test:
        type: boolean
        default: false
    steps:
    - run: sudo apt-get install -y  default-libmysqlclient-dev 
    - when:
        condition: << parameters.test >>
        steps:
        - run: sudo apt install -y mysql-client

  prepare_apt_ubuntu_default:
    parameters:
      test:
        type: boolean
        default: false
    steps:
    - run: sudo apt-get install -y  default-libmysqlclient-dev
    - when:
        condition: << parameters.test >>
        steps:
        - run: sudo apt install -y mysql-client

  prepare_apt_percona57:
    parameters:
      test:
        type: boolean
        default: false
    steps:
    - run: sudo percona-release setup -y ps57
    - when:
        condition: << parameters.test >>
        steps:
        - run: sudo apt-get install -y gdb screen time libperconaserverclient20 libperconaserverclient20-dev percona-server-client-5.7
    - unless:
        condition: << parameters.test >>
        steps:
        - run: sudo apt-get install -y gdb screen time libperconaserverclient20 libperconaserverclient20-dev

  prepare_apt_percona80:
    parameters:
      test:
        type: boolean
        default: false
    steps:
    - run: echo 'REPOSITORIES="tools"' | sudo tee /etc/default/percona-release
    - run: sudo percona-release setup -y ps80
    - run: sudo apt-get install -y gdb screen time libperconaserverclient21 libperconaserverclient21-dev
    - when:
        condition: << parameters.test >>
        steps:
        - run: sudo apt-get install -y percona-server-client

  prepare_apt_percona84:
    parameters:
      test:
        type: boolean
        default: false
    steps:
    - run: echo 'REPOSITORIES="tools"' | sudo tee /etc/default/percona-release
    - run: sudo percona-release setup -y ps-84-lts
    - run: sudo apt-get install -y gdb screen time libperconaserverclient24 libperconaserverclient24-dev
    - when:
        condition: << parameters.test >>
        steps:
        - run: sudo apt-get install -y percona-server-client

  prepare_apt_mysql80:
    parameters:
      test:
        type: boolean
        default: false
    steps:
    - run: echo "mysql-apt-config mysql-apt-config/select-product string Ok" | sudo debconf-set-selections
    - run: echo "mysql-apt-config mysql-apt-config/select-server string mysql-8.0-lts" | sudo debconf-set-selections
    - run: sudo rm /usr/share/keyrings/mysql-apt-config.gpg
    - run: echo "4" | DEBIAN_FRONTEND=noninteractive sudo dpkg-reconfigure mysql-apt-config
    - run: sudo apt-get update
    - run: sudo apt-get install -y gdb screen time libmysqlclient21 libmysqlclient-dev
    - when:
        condition: << parameters.test >>
        steps:
        - run: sudo apt-get install -y mysql-client

  prepare_apt_mysql84:
    parameters:
      test:
        type: boolean
        default: false
    steps:
    - run:
        command: |
          echo "mysql-apt-config mysql-apt-config/select-product string Ok" | sudo debconf-set-selections
          echo "mysql-apt-config mysql-apt-config/select-server string mysql-8.4-lts" | sudo debconf-set-selections
          sudo rm /usr/share/keyrings/mysql-apt-config.gpg
          echo "3" | DEBIAN_FRONTEND=noninteractive sudo dpkg-reconfigure mysql-apt-config
EOF
#          gpg --batch --yes --delete-keys BCA43417C3B485DD128EC6D4B7B3B788A8D3785C || true
#          curl -fsSL "https://keyserver.ubuntu.com/pks/lookup?op=get&search=0xB7B3B788A8D3785C" -o /tmp/fresh.asc
#          gpg --import /tmp/fresh.asc
#          rm -f /usr/share/keyrings/mysql-apt-config.gpg
#          gpg --output /usr/share/keyrings/mysql-apt-config.gpg --export BCA43417C3B485DD128EC6D4B7B3B788A8D3785C
cat <<EOF
          sudo apt-get update
          sudo apt-get install -y gdb screen time libmysqlclient24 libmysqlclient-dev
    - when:
        condition: << parameters.test >>
        steps:
        - run: sudo apt-get install -y mysql-client

  prepare_apt_mysql97:
    parameters:
      test:
        type: boolean
        default: false
    steps:
    - run: echo "mysql-apt-config mysql-apt-config/select-product string Ok" | sudo debconf-set-selections
    - run: echo "mysql-apt-config mysql-apt-config/select-server string mysql-9.7-lts" | sudo debconf-set-selections
    - run: sudo rm /usr/share/keyrings/mysql-apt-config.gpg
    - run: echo "4" | DEBIAN_FRONTEND=noninteractive sudo dpkg-reconfigure mysql-apt-config
    - run: sudo apt-get update
    - run: sudo apt-get install -y gdb screen time libmysqlclient24 libmysqlclient-dev
    - when:
        condition: << parameters.test >>
        steps:
        - run: sudo apt-get install -y mysql-client

  prepare_el_mysql_innovation:
    parameters:
      test:
        type: boolean
        default: false
    steps:
    - run: sudo yum install -y libasan gdb screen time mysql-community-libs mysql-community-devel
    - when:
        condition: << parameters.test >>
        steps:
        - run: sudo yum install -y mysql-community-client

  prepare_apt_mysql_innovation:
    parameters:
      test:
        type: boolean
        default: false
    steps:
    - run: echo "mysql-apt-config mysql-apt-config/select-product string Ok" | sudo debconf-set-selections
    - run: echo "mysql-apt-config mysql-apt-config/select-server string mysql-innovation" | sudo debconf-set-selections
    - run: sudo rm /usr/share/keyrings/mysql-apt-config.gpg
    - run: echo "4" | DEBIAN_FRONTEND=noninteractive sudo dpkg-reconfigure mysql-apt-config
    # mysql-apt-config shows mysql-innovation as selected but writes mysql-5.7
    # in mysql.list, so the repository line is written here
    - run:
        name: Use the mysql-innovation repository
        command: |
          . /etc/os-release
          echo "deb [signed-by=/usr/share/keyrings/mysql-apt-config.gpg] http://repo.mysql.com/apt/\${ID}/ \${VERSION_CODENAME} mysql-innovation" | sudo tee /etc/apt/sources.list.d/mysql.list
    - run: sudo apt-get update
    - run: sudo apt-get install -y gdb screen time libmysqlclient24 libmysqlclient-dev
    - when:
        condition: << parameters.test >>
        steps:
        - run: sudo apt-get install -y mysql-client

  prepare_apt_percona97:
    parameters:
      test:
        type: boolean
        default: false
    steps:
    # "percona-release setup" only knows hardcoded products and has none for
    # 9.7 yet: the repository is listed in REPOSITORIES and enabled directly
    - run: echo 'REPOSITORIES="tools ${all_vendors[percona97_2]}"' | sudo tee /etc/default/percona-release
    - run: sudo percona-release enable-only ${all_vendors[percona97_2]} release
    - run: sudo apt-get update
    - run: sudo apt-get install -y gdb screen time libperconaserverclient24 libperconaserverclient24-dev
    - when:
        condition: << parameters.test >>
        steps:
        - run: sudo apt-get install -y percona-server-client

  erase_packages_apt:
    steps:
    - run: sudo apt remove \$(dpkg -l | egrep -i "percona|mysql|mariadb" | awk  '{print \$2}' | egrep -v "release|apt|common") -y

  prepare_el7_mariadb1011:
    steps:
    - run: sudo bash /tmp/mariadb_repo_setup --skip-maxscale --mariadb-server-version "mariadb-10.11.11"
#    - run: yum-config-manager --disable mariadb-maxscale || true
    - run: sudo yum install -y libasan gdb screen time MariaDB-devel
    - run: sudo yum install -y libasan gdb screen time MariaDB-compat || true

  prepare_el7_mariadb1006:
    steps:
    - run: sudo bash /tmp/mariadb_repo_setup --skip-maxscale --mariadb-server-version "mariadb-10.6.21"
#    - run: yum-config-manager --disable mariadb-maxscale || true
    - run: sudo yum install -y libasan gdb screen time MariaDB-devel
    - run: sudo yum install -y libasan gdb screen time MariaDB-compat || true

  erase_packages_el:
    steps:
    - run: sudo yum -y erase \$(rpm -qa | egrep -i "percona|mysql|mariadb" | grep -v "percona-release") || true
EOF

# MariaDB: every version only differs on the repository (_2) given to mariadb_repo_setup
for vendor in ${list_mariadb_version[@]}
do
    cat <<EOF

  prepare_${all_vendors[${vendor}_0]}:
    steps:
    # The mariadb_repo_setup in the builder images is missing (trixie) or too
    # old to accept 13.x, so the current one is always downloaded
    - run: curl -fsSLo /tmp/mariadb_repo_setup_latest https://r.mariadb.com/downloads/mariadb_repo_setup || wget -qO /tmp/mariadb_repo_setup_latest https://r.mariadb.com/downloads/mariadb_repo_setup
    - run: sudo bash /tmp/mariadb_repo_setup_latest --skip-maxscale --mariadb-server-version "${all_vendors[${vendor}_2]}"

  prepare_apt_${all_vendors[${vendor}_0]}:
    parameters:
      test:
        type: boolean
        default: false
    steps:
    - run: sudo apt-get install -y gdb screen time libmariadbclient18 libmariadb-dev libmariadb-dev-compat || true
    - run: sudo apt-get install -y gdb screen time libmariadbclient18 libmariadb-dev libmariadb-dev-compat
    - when:
        condition: << parameters.test >>
        steps:
        - run: sudo apt-get install -y mariadb-client

  prepare_el_${all_vendors[${vendor}_0]}:
    steps:
    - prepare_${all_vendors[${vendor}_0]}
    - run: sudo yum install -y libasan gdb screen time MariaDB-devel
    - run: sudo yum install -y libasan gdb screen time MariaDB-compat || true
EOF
done




for os in el7 el9 el10
do
    for vendor in ${list_mysql_version[@]} 
    do
        echo "
  prepare_${all_os[${os}_0]}_${all_vendors[${vendor}_0]}:
    steps:
    - erase_packages_el
    - run: sudo rpm -U https://repo.mysql.com//${all_vendors[${vendor}_10]:-${all_vendors[${vendor}_0]}}-community-release-${os}.rpm
    - run: yum-config-manager --disable 'mysql*'
    - run: yum-config-manager --enable '${all_vendors[${vendor}_7]}'
    - prepare_el_${all_vendors[${vendor}_0]}
"
    done
done

os="el8"
for vendor in ${list_mysql_version[@]} 
do
  echo "
  prepare_el8_${all_vendors[${vendor}_0]}:
    steps:
    - erase_packages_el
    - run: sudo rpm -U https://repo.mysql.com//${all_vendors[${vendor}_10]:-${all_vendors[${vendor}_0]}}-community-release-${os}.rpm
    - run: yum-config-manager --disable 'mysql*'
    - run: yum-config-manager --enable '${all_vendors[${vendor}_7]}'
    - run: sudo dnf module disable mysql -y
    - prepare_el_mysql80
"
done

for os in el7 el9 el10
do
    for vendor in ${list_percona_version[@]}
    do
        echo "
  prepare_${all_os[${os}_0]}_${all_vendors[${vendor}_0]}:
    steps:
    - erase_packages_el
    - prepare_el_${all_vendors[${vendor}_0]}
"
    done
done

for vendor in ${list_percona_version[@]}
do
  echo "
  prepare_el8_${all_vendors[${vendor}_0]}:
    steps:
    - erase_packages_el
    - run: sudo dnf module disable mysql -y
    - prepare_el_${all_vendors[${vendor}_0]}
"
done

for os in el8 el9 el10
do
    for vendor in ${list_mariadb_version[@]}
    do
        echo "
  prepare_${all_os[${os}_0]}_${all_vendors[${vendor}_0]}:
    steps:
    - erase_packages_el
    - prepare_el_${all_vendors[${vendor}_0]}
"
    done
done



# On apt repositories OS the preparation
for os in ${list_ubuntu_os[@]} ${list_debian_os[@]}
do
    # For TIDB will be only with Percona57
    vendor=tidb
    echo "
  prepare_${all_os[${os}_0]}_${vendor}:
    parameters:
      test:
        type: boolean
        default: false
    steps:
    - erase_packages_apt
    - prepare_apt
    - run: sudo apt-get update
    - prepare_apt_percona57:
        test: << parameters.test >>
"
    # For Percona and MySQL will be the standar apt preparation
    for vendor in ${list_percona_version[@]} ${list_mysql_version[@]}
    do
echo "
  prepare_${all_os[${os}_0]}_${all_vendors[${vendor}_0]}:
    parameters:
      test:
        type: boolean
        default: false
    steps:
    - erase_packages_apt
    - prepare_apt
    - run: sudo apt-get update
    - prepare_apt_${all_vendors[${vendor}_0]}:
        test: << parameters.test >>
"
    done

    # For MariaDB we need some extra steps
    for vendor in ${list_mariadb_version[@]}
    do
echo "
  prepare_${all_os[${os}_0]}_${all_vendors[${vendor}_0]}:
    parameters:
      test:
        type: boolean
        default: false
    steps:
    - erase_packages_apt
    - prepare_apt
    - run: sudo apt-get update
    - prepare_${all_vendors[${vendor}_0]}
    - prepare_apt_${all_vendors[${vendor}_0]}:
        test: << parameters.test >>
"
    done
done

cat <<EOF
  prepare_el_percona57:
    parameters:
      test:
        type: boolean
        default: false
    steps:
    - run: percona-release setup -y ps57
    - run: dnf -y module disable mysql || true
    - run: yum -y install libasan gdb screen time Percona-Server-devel-57

  prepare_el_tidb:
    steps:
    - run: prepare_el_percona57

  prepare_el_percona80:
    steps:
    - run: echo 'REPOSITORIES="tools"' > /etc/default/percona-release
    - run: percona-release setup -y ps80
    - run: yum -y install libasan gdb screen time percona-server-devel

  prepare_el_percona84:
    steps:
    - run: echo 'REPOSITORIES="tools"' > /etc/default/percona-release
    - run: percona-release setup -y ps84-lts
    - run: yum -y install libasan gdb screen time percona-server-devel

  prepare_el_percona97:
    steps:
    # "percona-release setup" only knows hardcoded products and has none for
    # 9.7 yet: the repository is listed in REPOSITORIES and enabled directly
    - run: echo 'REPOSITORIES="tools ${all_vendors[percona97_2]}"' > /etc/default/percona-release
    - run: percona-release enable-only ${all_vendors[percona97_2]} release
    - run: yum -y install libasan gdb screen time percona-server-devel

  # Only in executors with ClickHouse servers (CLICKHOUSE_HOST is set): install
  # the single clickhouse binary as clickhouse-client and wait for every
  # server of the CLICKHOUSE_PORT* variables
  prepare_clickhouse_client:
    steps:
    - run:
        name: Install clickhouse-client ${clickhouse_version}
        command: |
          if [ -z "\${CLICKHOUSE_HOST:-}" ]
          then
            echo "No ClickHouse server in this executor"
            exit 0
          fi
          release=clickhouse-common-static-${clickhouse_version}
          curl -fsSL "https://github.com/ClickHouse/ClickHouse/releases/download/v${clickhouse_version}-stable/\${release}-\$(dpkg --print-architecture).tgz" |
            sudo tar -xz -C /usr/local/bin --strip-components=3 "\${release}/usr/bin/clickhouse"
          sudo ln -sf clickhouse /usr/local/bin/clickhouse-client
          clickhouse-client --version
          for port in \$(env | sed -n 's/^CLICKHOUSE_PORT[A-Za-z0-9_]*=//p' | sort -u)
          do
            for i in \$(seq 60)
            do
              version=\$(clickhouse-client --host "\${CLICKHOUSE_HOST}" --port "\${port}" --user "\${CLICKHOUSE_USER}" \${CLICKHOUSE_PASSWORD:+--password "\${CLICKHOUSE_PASSWORD}"} -q "SELECT version()" 2>/dev/null) && break
              sleep 2
            done
            if [ -z "\${version}" ]
            then
              echo "ClickHouse is not reachable on \${CLICKHOUSE_HOST}:\${port}"
              exit 1
            fi
            echo "ClickHouse \${version} on \${CLICKHOUSE_HOST}:\${port}"
            version=
          done

  compile:
    parameters:
      CMAKED:
        default: ""
        type: string
      expected_version:
        description: Regex that must follow "built against " in --version, empty to skip the check
        default: ""
        type: string
    steps:
    - run:
        command: |
          source /etc/profile.d/sh.local || true
    - run: rm -f CMakeCache.txt
    - run: make clean || true
    - run: cmake . <<parameters.CMAKED>>
    - run: make VERBOSE=1
    # Before the tests, so that they run with the installed default config
    # file (/etc/mydumper.cnf), as mydumper and myloader do once installed
    - run: sudo make install
    - run:
        name: Run unit tests
        command: ctest --output-on-failure
    - run:
        name: Check client library reported by --version
        command: |
          for bin in ./mydumper ./myloader
          do
            out=\$(\$bin --version)
            echo "\$out"
            if [ -n '<< parameters.expected_version >>' ] && ! echo "\$out" | grep -Eq 'built against << parameters.expected_version >>'
            then
              echo "ERROR: \$bin expected to be built against '<< parameters.expected_version >>'"
              exit 1
            fi
          done

  compile_and_test_mydumper:
    parameters:
      test:
        type: boolean
        default: true
      expected_version:
        default: ""
        type: string
    steps:
    - prepare_clickhouse_client
    - compile:
        expected_version: << parameters.expected_version >>
    - when:
        condition: << parameters.test >>
        steps:
        - run:
            name: Replication test
            command: bash ./test/test_replication.sh --replica-port 3307
        - run: bash ./test_mydumper.sh -c 34:50 --skip-dynamic -d SSL --replica-port 3307
        - run: bash ./test_mydumper.sh -d SSL --replica-port 3307
    - store_artifacts:
        path: /tmp/stream.sql
        destination: stream.sql
    - store_artifacts:
        path: /tmp/test_mydumper.log.tmp
        destination: test_mydumper.log
    - store_artifacts:
        path: /tmp/test_myloader.log.tmp
        destination: test_loader.log
    - store_artifacts:
        path: /tmp/data/

  set_env_vars:
    steps:
    - run:
        command: |
          if [ -z \${CIRCLE_TAG+x} ] ; then echo 'export CIRCLE_TAG="v0.11.1"' >> "\$BASH_ENV"; fi
          echo 'export MYDUMPER_VERSION=\$(  echo "\${CIRCLE_TAG:1}" | cut -d'-' -f1 ) ' >> "\$BASH_ENV"
          echo 'export MYDUMPER_REVISION=\$(  echo "\${CIRCLE_TAG:1}" | cut -d'-' -f2 ) ' >> "\$BASH_ENV"
          cat /etc/profile.d/sh.local >> "\$BASH_ENV" || true
          cat \$BASH_ENV
          source "\$BASH_ENV"

jobs:

EOF

for os in ${list_ubuntu_os[@]} ${list_debian_os[@]} ${list_el_os[@]}
do
    for vendor in ${list_all_vendors[@]} tidb
    do
        cat <<EOF
  compile_and_test_mydumper_in_${all_os[${os}_0]}_${all_vendors[${vendor}_0]}:
    parameters:
      test:
        type: boolean
        default: false
      this_executor:
        type: string
        default: ${all_os[${os}_0]}
    executor: << parameters.this_executor >>
    resource_class: large
    steps:
    - checkout
    - prepare_${all_os[${os}_0]}_${all_vendors[${vendor}_0]}:
        test: << parameters.test >>
    - compile_and_test_mydumper:
        test: << parameters.test >>
        expected_version: '${all_vendors[${vendor}_8]}'
    - persist_to_workspace:
         root: /tmp/src/mydumper
         paths:
           - .

EOF
    done
done




for os in ${list_ubuntu_os[@]} ${list_debian_os[@]} ${list_el_os[@]}
do
  cat <<EOF
  compile_and_test_mydumper_in_${all_os[${os}_0]}:
    parameters:
      test:
        type: boolean
        default: false
      this_executor:
        type: string
        default: ${all_os[${os}_0]}
    executor: << parameters.this_executor >>
    resource_class: large
    steps:
EOF
    for vendor in ${all_os[${os}_4]}
    do
        cat <<EOF
    - checkout
    - prepare_${all_os[${os}_0]}_${all_vendors[${vendor}_0]}
    - compile_and_test_mydumper:
        test: << parameters.test >>
        expected_version: '${all_vendors[${vendor}_8]}'
EOF
    done
    cat <<EOF
    - persist_to_workspace:
         root: /tmp/src/mydumper
         paths:
           - .

EOF
done

# Compiles once and runs the test suite against every server of the
# all_databases executor. Each test step runs even if a previous one failed.
cat <<EOF
  compile_and_test_mydumper_in_${all_databases_os}_all_databases:
    executor: ${all_databases_os}_all_databases
    resource_class: large
    steps:
    - checkout
    - prepare_${all_databases_os}_${all_vendors[${all_databases_client}_0]}:
        test: true
    - compile_and_test_mydumper:
        test: false
        expected_version: '${all_vendors[${all_databases_client}_8]}'
EOF
# TiDB frees memory (Go GC) by tidb_server_memory_limit, by default 80% of the
# memory it detects, which here may be the host's and not the job's. It then
# grew until the kernel killed it during the migrations into it, on master
# too. With an explicit limit it frees memory early; past it, TiDB cancels the
# biggest query instead.
if [[ " ${all_databases_vendors[*]} " == *" tidb "* ]]
then
    cat <<EOF
    - run:
        name: Limit TiDB memory
        command: |
          tidb_mysql="mysql --protocol=tcp -h \${MYSQL_HOST} -P \${MYSQL_PORT_tidb} -u root"
          \${tidb_mysql} -e "SELECT @@GLOBAL.tidb_server_memory_limit AS default_limit"
          \${tidb_mysql} -e "SET GLOBAL tidb_server_memory_limit = '${all_databases_tidb_memory_limit}'"
          \${tidb_mysql} -e "SELECT @@GLOBAL.tidb_server_memory_limit AS limit_for_ci"
EOF
fi
# Migration steps: every server into itself (test_mydumper.sh drops the
# databases of the test between the backup and the restore); inside a family
# (MySQL/Percona or MariaDB) only from an older to a newer version; between
# families (TiDB is one of its own) both ways; the all_databases_target_only
# servers are only a source for themselves.
vendor_family() {
    case $1 in
      mariadb*) echo mariadb ;;
      tidb) echo tidb ;;
      *) echo mysql ;;
    esac
}
for (( s=0; s<${#all_databases_vendors[@]}; s++ ))
do
  for (( t=0; t<${#all_databases_vendors[@]}; t++ ))
  do
    source_vendor=${all_databases_vendors[$s]}
    target_vendor=${all_databases_vendors[$t]}
    if (( s != t ))
    then
        [[ " ${all_databases_target_only[*]} " == *" ${source_vendor} "* ]] && continue
        if [ "$(vendor_family ${source_vendor})" = "$(vendor_family ${target_vendor})" ] && (( t < s ))
        then
            continue
        fi
    fi
    source_db=${all_vendors[${source_vendor}_0]}
    target_db=${all_vendors[${target_vendor}_0]}
    cat <<EOF
    - run:
        name: Backup from ${source_db} and restore into ${target_db}
        when: always
        command: |
          SOURCE_DB=${source_db}
          SOURCE_PORT=\${MYSQL_PORT_${source_db}}
          TARGET_DB=${target_db}
          TARGET_PORT=\${MYSQL_PORT_${target_db}}
          echo "Source (mydumper): \${SOURCE_DB} on \${MYSQL_HOST}:\${SOURCE_PORT}"
          echo "Target (myloader): \${TARGET_DB} on \${MYSQL_HOST}:\${TARGET_PORT}"
          export MYSQL_TCP_PORT=\${SOURCE_PORT}
          bash ./test_mydumper.sh -c 1:1 -d SSL --replica-port \${TARGET_PORT} --source-db '${all_vendors[${source_vendor}_9]}' --target-db '${all_vendors[${target_vendor}_9]}'
EOF
    # TiDB does not support encryption at rest
    if [ "${source_vendor}" != tidb ] && [ "${target_vendor}" != tidb ]
    then
        echo "          bash ./test_mydumper.sh -c 1:1 -d SSL --encrypt-tables --replica-port \${TARGET_PORT} --source-db '${all_vendors[${source_vendor}_9]}' --target-db '${all_vendors[${target_vendor}_9]}'"
    fi
  done
done
# Migrations into ClickHouse: from every source server, a --format=CLICKHOUSE
# dump imported with clickhouse-client (test/test_clickhouse_format.sh); with
# myloader, which creates its tables, sakila too
for source_vendor in ${all_databases_vendors[@]}
do
  [[ " ${all_databases_target_only[*]} " == *" ${source_vendor} "* ]] && continue
  source_db=${all_vendors[${source_vendor}_0]}
  for ch in ${all_databases_clickhouse[@]}
  do
    target_db=${all_clickhouse[${ch}_0]}
    cat <<EOF
    - run:
        name: Backup from ${source_db} and restore into ${target_db}
        when: always
        command: |
          export MYSQL_TCP_PORT=\${MYSQL_PORT_${source_db}}
          export CLICKHOUSE_PORT=\${CLICKHOUSE_PORT_${target_db}}
          export CLICKHOUSE_MYSQL_PORT=${all_clickhouse[${ch}_4]}
          echo "Source (mydumper): ${source_db} on \${MYSQL_HOST}:\${MYSQL_TCP_PORT}"
          echo "Target (clickhouse-client, myloader for sakila): ${target_db} on \${CLICKHOUSE_HOST}:\${CLICKHOUSE_PORT}"
EOF
    # As in test_mydumper.sh: the standalone TiDB has no GC worker, and
    # mydumper needs a GC safe point to read at a tidb_snapshot
    if [ "${source_vendor}" = tidb ]
    then
        echo "          mysql --protocol=tcp -h \${MYSQL_HOST} -P \${MYSQL_TCP_PORT} -u root -e \"INSERT IGNORE INTO mysql.tidb VALUES ('tikv_gc_safe_point', '20000101-00:00:00.000 +0000', 'CI: standalone TiDB has no GC worker')\""
    fi
    echo "          CLICKHOUSE_TEST_REQUIRE_DB=1 bash ./test/test_clickhouse_format.sh ./mydumper ./mydumper.cnf ./myloader"
  done
done
# Migrations from ClickHouse: into every server, sakila goes into ClickHouse,
# mydumper dumps it from ClickHouse (MySQL protocol port, [mydumper_clickhouse]),
# adapt_backup_to_target.sh adapts the backup and myloader restores it, and the
# values must be the ones of the original (test/test_clickhouse_adapt_backup.sh)
for ch in ${all_databases_clickhouse[@]}
do
  source_db=${all_clickhouse[${ch}_0]}
  for target_vendor in ${all_databases_vendors[@]}
  do
    target_db=${all_vendors[${target_vendor}_0]}
    cat <<EOF
    - run:
        name: Backup from ${source_db} and restore into ${target_db}
        when: always
        command: |
          export MYSQL_TCP_PORT=\${MYSQL_PORT_${target_db}}
          export CLICKHOUSE_MYSQL_PORT=${all_clickhouse[${ch}_4]}
          echo "Source (mydumper): ${source_db} on \${CLICKHOUSE_HOST}:\${CLICKHOUSE_MYSQL_PORT}"
          echo "Target (myloader): ${target_db} on \${MYSQL_HOST}:\${MYSQL_TCP_PORT}"
EOF
    # sakila is dumped from TiDB on its way into ClickHouse: it needs a GC safe
    # point, as in the steps from TiDB into ClickHouse
    if [ "${target_vendor}" = tidb ]
    then
        echo "          mysql --protocol=tcp -h \${MYSQL_HOST} -P \${MYSQL_TCP_PORT} -u root -e \"INSERT IGNORE INTO mysql.tidb VALUES ('tikv_gc_safe_point', '20000101-00:00:00.000 +0000', 'CI: standalone TiDB has no GC worker')\""
    fi
    echo "          CLICKHOUSE_TEST_REQUIRE_DB=1 bash ./test/test_clickhouse_adapt_backup.sh ./mydumper ./myloader ./mydumper.cnf"
  done
  # Into itself, as another database; the original sakila is in a MySQL server
  original_db=${all_vendors[${all_databases_clickhouse_original}_0]}
  cat <<EOF
    - run:
        name: Backup from ${source_db} and restore into ${source_db}
        when: always
        command: |
          export MYSQL_TCP_PORT=\${MYSQL_PORT_${original_db}}
          export CLICKHOUSE_MYSQL_PORT=${all_clickhouse[${ch}_4]}
          echo "Source (mydumper) and target (myloader): ${source_db} on \${CLICKHOUSE_HOST}:\${CLICKHOUSE_MYSQL_PORT}"
          echo "Original sakila: ${original_db} on \${MYSQL_HOST}:\${MYSQL_TCP_PORT}"
          CLICKHOUSE_TEST_REQUIRE_DB=1 bash ./test/test_clickhouse_adapt_backup.sh ./mydumper ./myloader ./mydumper.cnf clickhouse
EOF
done
echo







for arch in ${list_arch[@]}
do
    for os in ${list_el_os[@]}
    do
        for vendor in ${list_all_vendors[@]}
        do
echo "  build_${all_os[${os}_0]}_${all_vendors[${vendor}_0]}_${all_arch[${arch}_rpm]}:
    executor: ${all_os[${os}_0]}
    resource_class: ${all_arch[${arch}_resource_class]}
    steps:
    - checkout"
if [ "${all_os[${os}_0]}_${all_vendors[${vendor}_0]}_${all_arch[${arch}_rpm]}" != "${build_man_os}" ]
then
echo '    - attach_workspace:
        at: /tmp/man'
fi
echo "    - set_env_vars
    - prepare_${os}_${all_vendors[${vendor}_0]}
    - run: mkdir -p /tmp/package
    - run: yum -y install rpmdevtools
    - compile:
        CMAKED: \"-DMYSQL_LIBRARIES_mysqlclient:FILEPATH=/usr/lib64/mysql/libmysqlclient.a\"
        expected_version: '${all_vendors[${vendor}_8]}'
    - run: if (( \$(nm ./mydumper | grep -i mysql | grep \" T \" | wc -l) < 40 )); then false; fi
    - run: mkdir -p /tmp/src/mydumper/${all_os[${os}_0]}_${all_vendors[${vendor}_0]}_${all_arch[${arch}_rpm]}
    - run: cp /tmp/man/mydumper.1.gz /tmp/man/myloader.1.gz mydumper.cnf mydumper myloader /tmp/src/mydumper/${all_os[${os}_0]}_${all_vendors[${vendor}_0]}_${all_arch[${arch}_rpm]}/
    - run: ./package/build.sh \${MYDUMPER_VERSION} \${MYDUMPER_REVISION} rpm ${all_os[${os}_0]}_${all_vendors[${vendor}_0]}_${all_arch[${arch}_rpm]} ${all_arch[${arch}_rpm]}"
#        command: |
#          if [ -z ${CIRCLE_TAG+x} ];
#          then
#            export MYDUMPER_VERSION=\"9.9.9\"
#            export MYDUMPER_REVISION=\"9\"
#          fi
#          ./package/build.sh \${MYDUMPER_VERSION} \${MYDUMPER_REVISION} rpm ${all_os[${os}_0]}_${all_vendors[${vendor}_0]}_${all_arch[${arch}_rpm]} ${all_arch[${arch}_rpm]}"
echo "    - persist_to_workspace:
         root: /tmp/package
         paths:
           - ."
if [ "${all_os[${os}_0]}_${all_vendors[${vendor}_0]}_${all_arch[${arch}_rpm]}" = "${build_man_os}" ]
then
echo "    - persist_to_workspace:
         root: /tmp/man
         paths:
           - ."
fi
        done
    done
done

for arch in ${list_arch[@]}
do
    for os in ${list_ubuntu_os[@]} ${list_debian_os[@]}
    do
        for vendor in ${list_all_vendors[@]}
        do
echo "  build_${all_os[${os}_0]}_${all_vendors[${vendor}_0]}_${all_arch[${arch}_deb]}:
    executor: ${all_os[${os}_0]}
    resource_class: ${all_arch[${arch}_resource_class]}
    parameters:
      build_man:
        type: boolean
        default: false
    
    steps:
    - checkout"
if [ "${all_os[${os}_0]}_${all_vendors[${vendor}_0]}_${all_arch[${arch}_deb]}" != "${build_man_os}" ]
then
echo '    - attach_workspace:
        at: /tmp/man'
fi
echo "    - set_env_vars
    - prepare_${all_os[${os}_0]}_${all_vendors[${vendor}_0]}
    - run: sudo apt install -y fakeroot
    - run: mkdir -p /tmp/man/
    - compile:
        CMAKED: \"-DMYSQL_LIBRARIES_${all_vendors[${vendor}_3]}:FILEPATH=/usr/lib/${all_arch[${arch}_rpm]}-linux-gnu/lib${all_vendors[${vendor}_4]}.a\"
        expected_version: '${all_vendors[${vendor}_8]}'
    - run: if (( \$(nm ./mydumper | grep -i mysql | grep \" T \" | wc -l) < 40 )); then false; fi
    - when:
        condition: << parameters.build_man >>
        steps:
        - run: git submodule update --init docs/
        - run: sudo apt-get install pip sphinx-common
        - run: pip install furo sphinx_copybutton sphinx-inline-tabs
        - run: 
            command: |
              cd docs
              cmake . -DWITH_HTML=OFF
              make
              gzip man/mydumper.1 man/myloader.1
              cp man/mydumper.1.gz  man/myloader.1.gz /tmp/man/
    - run: mkdir -p /tmp/src/mydumper/${all_os[${os}_0]}_${all_vendors[${vendor}_0]}_${all_arch[${arch}_deb]}/etc
    - run: cp /tmp/man/mydumper.1.gz /tmp/man/myloader.1.gz  mydumper.cnf mydumper myloader /tmp/src/mydumper/${all_os[${os}_0]}_${all_vendors[${vendor}_0]}_${all_arch[${arch}_deb]}/
    - run: ./package/build.sh \${MYDUMPER_VERSION} \${MYDUMPER_REVISION} deb ${all_os[${os}_0]}_${all_vendors[${vendor}_0]}_${all_arch[${arch}_deb]} ${all_arch[${arch}_deb]}"
#        command: |
#          if [ -z ${CIRCLE_TAG+x} ];
#          then
#            export MYDUMPER_VERSION=\"9.9.9\"
#            export MYDUMPER_REVISION=\"9\"
#          fi
#          ./package/build.sh \${MYDUMPER_VERSION} \${MYDUMPER_REVISION} deb ${all_os[${os}_0]}_${all_vendors[${vendor}_0]}_${all_arch[${arch}_deb]} ${all_arch[${arch}_deb]}"
echo '    - persist_to_workspace:
         root: /tmp/package
         paths:
           - .'
if [ "${all_os[${os}_0]}_${all_vendors[${vendor}_0]}_${all_arch[${arch}_deb]}" = "${build_man_os}" ]
then
echo '    - persist_to_workspace:
         root: /tmp/man
         paths:
           - .'
fi
        done
    done
done

echo '
  publish-github-release:
    docker:
      - image: cibuilds/github:0.10
    steps:
    - attach_workspace:
        at: /tmp/package
    - run:
        command: |
          rm /tmp/package/mydumper.1.gz /tmp/package/myloader.1.gz
          ghr -t ${GITHUB_TOKEN} -u ${CIRCLE_PROJECT_USERNAME} -r ${CIRCLE_PROJECT_REPONAME} -c ${CIRCLE_SHA1} -b "$( cd /tmp/package/; echo -e "MD5s:\n\`\`\`"; md5sum * ;echo -e "\`\`\`\nSHA1s:\n\`\`\`"; sha1sum * ; echo -e "\`\`\`\nSHA256s:\n\`\`\`"; sha256sum * ;echo -e "\`\`\`\n" )" -prerelease -draft -delete ${CIRCLE_TAG} /tmp/package'

echo -n '
  publish-repository:
    docker:
      - image: mydumper/mydumper-builder-noble
    steps:
    - run: sudo apt update
    - run: sudo apt install -y git dpkg-dev apt-utils createrepo-c rpm reprepro
    - attach_workspace:
        at: /tmp/package    
    - run: echo ${MYDUMPER_REPO_PK} | base64 -d | gpg --import
    - run: git clone --no-checkout --filter=tree:0 https://github.com/mydumper/mydumper_repo.git mydumper_repo
    - run:
        command: |
          cd mydumper_repo/
          export DIR_SUFFIX="." && [ $(($(echo "${CIRCLE_TAG}" | cut -d'.' -f3 | cut -d'-' -f1)%2)) -eq 0 ] && export DIR_SUFFIX="testing"
          export APT_REPO="main" && [ $(($(echo "${CIRCLE_TAG}" | cut -d'.' -f3 | cut -d'-' -f1)%2)) -eq 0 ] && export APT_REPO="testing"
          export REPREPRO_OPTIONS="" && [ $(($(echo "${CIRCLE_TAG}" | cut -d'.' -f3 | cut -d'-' -f1)%2)) -eq 0 ] && export REPREPRO_OPTIONS=" -C testing "
          export BASE_PATH=$(pwd)
          export UBUNTU_PATH="apt/ubuntu"
          export DEBIAN_PATH="apt/debian"
          export YUM_PATH="yum"
          git config --global user.name "David Ducos"
          git config --global user.email "david.ducos@gmail.com"
          git checkout HEAD yum/rpmmacros
          cp yum/rpmmacros ~/.rpmmacros
          git remote set-url origin https://x-access-token:${GITHUB_TOKEN}@github.com/mydumper/mydumper_repo.git
          git reset HEAD
          mkdir -p $UBUNTU_PATH $DEBIAN_PATH $YUM_PATH'
	  
echo -n '
          cd ${BASE_PATH}
          cd ${UBUNTU_PATH}
          git checkout conf dists db'
for i in ${list_ubuntu_os[@]} ; do
echo -n '
          reprepro ${REPREPRO_OPTIONS}'" includedeb ${i} /tmp/package/mydumper*${i}*deb"
done
echo -n '
          git add $(find -type f)
          git ls-files pool | { grep -vxF -f <(grep -h ^Filename: $(find dists -name Packages) | cut -d" " -f2) || true; } | xargs -r git rm -q --cached
          cd ${BASE_PATH}
          cd ${DEBIAN_PATH}
          git checkout conf dists db'
for i in ${list_debian_os[@]} ; 
do
echo -n ' 
          reprepro ${REPREPRO_OPTIONS}'" includedeb ${i} /tmp/package/mydumper*${i}*deb"
done
echo -n '
          git add $(find -type f)
          git ls-files pool | { grep -vxF -f <(grep -h ^Filename: $(find dists -name Packages) | cut -d" " -f2) || true; } | xargs -r git rm -q --cached
          cd ${BASE_PATH}
          cd ${YUM_PATH}'
echo -n '
          gpg --export -a 79EA15C0E82E34BA > key.asc
          rpm --import key.asc
          rpm -q gpg-pubkey --qf "%{name}-%{version}-%{release} --> %{summary}\n"'

for i in ${list_el_os_without_el[@]} ; do
echo -n "
          mkdir -p ${i}/"
echo -n '${DIR_SUFFIX}/'
echo -n '
          cp '
echo -n "/tmp/package/mydumper*el${i}*rpm ${i}/"
echo -n '${DIR_SUFFIX}/'
echo -n "
          cd ${i}/"
echo -n '${DIR_SUFFIX}/
          git rm -q --cached --ignore-unmatch -- ":(glob)*.rpm"
          rpm --addsign  *.rpm
          git add *.rpm'
echo -n '
          createrepo_c --update . 
          git add repodata
          cd ${BASE_PATH}
          cd ${YUM_PATH}'
done

echo '
          cd ${BASE_PATH}
          git commit -m "Upload repo files ${CIRCLE_TAG}" && git push'

echo '
    - run: 
        command: |
          git clone https://github.com/mydumper/mydumper.git mydumper
          cd mydumper
          git remote set-url origin https://x-access-token:${GITHUB_TOKEN}@github.com/mydumper/mydumper.git
          curl https://github.com/mydumper/mydumper_repo/info/refs?service=git-upload-pack --output ../latest_commit
          git update-index --cacheinfo 160000,$(head -2 ../latest_commit | tail -1 | cut -b9-48),repo
          git commit -am "[skip ci] Auto updated submodule references" && git push

  update_repo:
    docker:
      - image: mydumper/mydumper-builder-noble
    steps:
    - run:
        command: |
          git config --global user.name "David Ducos"
          git config --global user.email "david.ducos@gmail.com"
          git clone https://github.com/mydumper/mydumper.git mydumper
          cd mydumper
          git remote set-url origin https://x-access-token:${GITHUB_TOKEN}@github.com/mydumper/mydumper.git
          curl https://github.com/mydumper/mydumper_repo/info/refs?service=git-upload-pack --output ../latest_commit
          git update-index --cacheinfo 160000,$(head -2 ../latest_commit | tail -1 | cut -b9-48),repo
          git commit -am "[skip ci] Auto updated submodule references" && git push



parameters:
  my_trigger_parameter:
    type: string
    default: ""


workflows:
  version: 2

  api-update-repo:
    when: << pipeline.parameters.my_trigger_parameter >>
    jobs:
    - update_repo

#  api-update-repo-commit:
#    when: 
#      not: << pipeline.parameters.my_trigger_parameter >>
#    jobs:
#    - update_repo

  mydumper:
    jobs:
    - compile_and_test_mydumper_in_resolute_all_databases'



#for lc in ${!list_compile[@]}
#do

#  if [ "build" = "$1" ]
#  then

#    echo "    - compile_and_test_mydumper_in_${list_compile[${lc}]}:"
#    echo '        filters:
#          branches:
#            ignore: /.*/
#          tags:
#            only: /^v\d+\.\d+\.\d+-\d+$/'
#  else
#    echo "    - compile_and_test_mydumper_in_${list_compile[${lc}]}"
#  fi
#done


for os in ${list_ubuntu_os[@]} ${list_debian_os[@]} ${list_el_os[@]}
do
  echo "    - compile_and_test_mydumper_in_${all_os[${os}_0]}"
done



for lt in ${!list_test[@]}
do
echo "    - compile_and_test_mydumper_in_${list_test[${lt}]}:
        test: true
        this_executor: ${list_test[${lt}]}"
if [ "build" = "$1" ]
then
echo '        filters:
          branches:
            ignore: /.*/
          tags:
            only: /^v\d+\.\d+\.\d+-\d+$/'

fi
done

for os in ${list_build[@]}
do
echo "    - build_${os}:"
if [ "${os}" = "${build_man_os}" ]
then
echo "        build_man: true"
else
echo "        requires:
          - build_${build_man_os}"
fi

# Comment next 5 lines if you want to build
if [ "build" != "$1" ]
then
echo '        filters:
          branches:
            ignore: /.*/
          tags:
            only: /^v\d+\.\d+\.\d+-\d+$/'
fi
done

echo '
    - publish-github-release:
        requires:'
for os in ${!list_build[@]}
do
echo "          - build_${list_build[${os}]}"
done
echo '        filters:
          branches:
            ignore: /.*/
          tags:
#            only: /.*/
            only: /^v\d+\.\d+\.\d+-\d+$/

    - publish-repository:
        requires:
          - publish-github-release
        filters:
          branches:
            ignore: /.*/
          tags:
#            only: /.*/
            only: /^v\d+\.\d+\.\d+-\d+$/
'
